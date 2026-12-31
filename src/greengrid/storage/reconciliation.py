import json
import re

from datetime import datetime, timedelta, timezone
from dataclasses import dataclass
from typing import Any


PRODUCTION_VOLUME = "/Volumes/greengrid/raw/source_files"

TEST_VOLUME = (
    "/Volumes/greengrid/raw/reconciliation_test_files"
)

ALLOWED_SOURCES = {
    "repd",
    "elexon",
    "weather",
    "prices",
    "weather_reference",
}

ALLOWED_TRANSFER_STATUSES = {
    "uploaded_unverified",
    "transfer_uncertain",
}


@dataclass
class ReconciliationResult:
    reconciliation_df: Any
    source_summary_df: Any
    status_summary_df: Any
    summary: dict[str, Any]
    passed: bool


# 1. Validate configuration.


def validate_volume_path(volume_path: str) -> None:

    if volume_path in {
        PRODUCTION_VOLUME,
        TEST_VOLUME,
    }:
        return

    test_pattern = (
        re.escape(TEST_VOLUME)
        + r"/(?:[A-Za-z0-9_-]+/)*[A-Za-z0-9_-]+"
    )

    if re.fullmatch(test_pattern, volume_path):
        return

    raise ValueError("Invalid reconciliation volume path.")


def validate_manifest_filename(filename: str) -> None:

    if not re.fullmatch(
        r"manifest_[A-Za-z0-9_-]+\.json",
        filename,
    ):
        raise ValueError("Invalid manifest filename.")


def normalize_remote_path(
    path: str,
    volume_path: str,
) -> str:

    normalized = path.removeprefix("dbfs:")
    prefix = f"{volume_path}/"

    if not normalized.startswith(prefix):
        raise ValueError(
            f"File outside reconciliation volume: {path}"
        )

    relative_path = normalized[len(prefix):]

    if not relative_path:
        raise ValueError("Empty relative file path.")

    return relative_path


def is_nonnegative_integer(value: object) -> bool:

    return type(value) is int and 0 <= value <= 2**63 - 1


# 2. Validate manifest headers and file records.


def validate_manifest(
    manifest: Any,
    volume_path: str,
) -> list[dict[str, Any]]:

    validate_volume_path(volume_path)

    if not isinstance(manifest, dict):
        raise ValueError("Manifest must be a JSON object.")

    if manifest.get("destination_volume") != volume_path:
        raise ValueError(
            "Manifest destination volume mismatch."
        )

    timestamp = manifest.get("created_at_utc")

    if not isinstance(timestamp, str) or not timestamp:

        raise ValueError(
            "Manifest creation timestamp is missing."
        )

    try:
        parsed = datetime.fromisoformat(
            timestamp.replace("Z", "+00:00")
        )

    except ValueError as exc:
        raise ValueError(
            "Invalid manifest creation timestamp."
        ) from exc

    if parsed.utcoffset() != timedelta(0):
        raise ValueError(
            "Manifest creation timestamp must be UTC."
        )

    file_count = manifest.get("file_count")
    total_bytes = manifest.get("total_bytes")
    files = manifest.get("files")

    if (
        not is_nonnegative_integer(file_count)
        or file_count == 0
    ):
        raise ValueError(
            "Manifest file count must be positive."
        )

    if not is_nonnegative_integer(total_bytes):
        raise ValueError(
            "Invalid manifest total bytes."
        )

    if not isinstance(files, list) or not files:
        raise ValueError(
            "Manifest file inventory is empty or invalid."
        )

    if len(files) != file_count:
        raise ValueError(
            "Manifest declared file count mismatch."
        )

    expected_records: list[dict[str, Any]] = []

    seen_paths: set[str] = set()

    for record in files:

        if not isinstance(record, dict):
            raise ValueError("Invalid manifest file record.")

        source = record.get("source")
        relative_path = record.get("relative_path")
        size_bytes = record.get("size_bytes")
        checksum = record.get("sha256")
        status = record.get("status")

        if (
            not isinstance(source, str)
            or source not in ALLOWED_SOURCES
        ):
            raise ValueError(
                f"Invalid manifest source: {source}"
            )

        if (
            not isinstance(relative_path, str)
            or not re.fullmatch(
                r"[A-Za-z0-9_]+/[^/\\]+",
                relative_path,
            )
        ):
            raise ValueError("Invalid relative file path.")

        directory, filename = relative_path.split("/")

        if (
            directory != source
            or filename in {".", ".."}
        ):
            raise ValueError(
                f"Invalid relative file path: {relative_path}"
            )

        if not is_nonnegative_integer(size_bytes):
            raise ValueError(
                f"Invalid file size: {relative_path}"
            )

        if (
            not isinstance(checksum, str)
            or not re.fullmatch(
                r"[a-f0-9]{64}",
                checksum,
            )
        ):
            raise ValueError(
                f"Invalid SHA-256 checksum: {relative_path}"
            )

        if (
            not isinstance(status, str)
            or status not in ALLOWED_TRANSFER_STATUSES
        ):
            raise ValueError(
                f"Invalid transfer status: {relative_path}"
            )

        if relative_path in seen_paths:
            raise ValueError(
                f"Duplicate manifest destination path: "
                f"{relative_path}"
            )

        seen_paths.add(relative_path)

        expected_records.append({
            "source": source,
            "relative_path": relative_path,
            "expected_size_bytes": size_bytes,
            "expected_sha256": checksum,
            "transfer_status": status,
        })

    calculated_total_bytes = sum(
        record["expected_size_bytes"]
        for record in expected_records
    )

    if calculated_total_bytes != total_bytes:
        raise ValueError(
            "Manifest total bytes mismatch."
        )

    return expected_records


# 3. Load the remote manifest.


def load_manifest(
    spark: Any,
    volume_path: str,
    manifest_filename: str,
) -> Any:

    validate_volume_path(volume_path)
    validate_manifest_filename(manifest_filename)

    manifest_path = (
        f"{volume_path}/_manifests/{manifest_filename}"
    )

    rows = (
        spark.read
        .format("binaryFile")
        .load(manifest_path)
        .select("content")
        .collect()
    )

    if len(rows) != 1:
        raise ValueError(
            "Expected exactly one manifest file."
        )

    return json.loads(
        bytes(rows[0]["content"])
    )


# 4. Discover remote files.


def discover_remote_files(
    dbutils: Any,
    directory: str,
) -> list[str]:

    discovered: list[str] = []

    for item in dbutils.fs.ls(directory):

        if item.isDir():

            discovered.extend(
                discover_remote_files(
                    dbutils,
                    item.path,
                )
            )

        else:
            discovered.append(item.path)

    return discovered


def discover_source_files(
    dbutils: Any,
    volume_path: str,
    sources: set[str],
) -> list[str]:

    validate_volume_path(volume_path)

    existing_directories = {
        item.name.rstrip("/")
        for item in dbutils.fs.ls(volume_path)
        if item.isDir()
    }

    paths: list[str] = []

    for source in sorted(sources):

        if source not in ALLOWED_SOURCES:
            raise ValueError(f"Invalid source: {source}")

        if source not in existing_directories:
            continue

        paths.extend(
            discover_remote_files(
                dbutils,
                f"{volume_path}/{source}/",
            )
        )

    relative_paths = [
        normalize_remote_path(
            path,
            volume_path,
        )
        for path in paths
    ]

    if len(relative_paths) != len(set(relative_paths)):
        raise ValueError(
            "Duplicate remote file paths discovered."
        )

    return paths


# 5. Calculate remote sizes and SHA-256 checksums.


def calculate_actual_inventory(
    spark: Any,
    remote_paths: list[str],
    volume_path: str,
) -> list[dict[str, Any]]:

    # PySpark is supplied by Databricks.
    from pyspark.sql import functions as F  # pyright: ignore[reportMissingImports]

    if not remote_paths:
        return []

    rows = (
        spark.read
        .format("binaryFile")
        .load(remote_paths)
        .select(
            "path",
            F.col("length").alias("actual_size_bytes"),
            F.sha2(
                F.col("content"),
                256,
            ).alias("actual_sha256"),
        )
        .collect()
    )

    actual_records = [
        {
            "relative_path": normalize_remote_path(
                row["path"],
                volume_path,
            ),
            "actual_size_bytes": row["actual_size_bytes"],
            "actual_sha256": row["actual_sha256"],
        }
        for row in rows
    ]

    expected_paths = {
        normalize_remote_path(
            path,
            volume_path,
        )
        for path in remote_paths
    }

    actual_paths = {
        record["relative_path"]
        for record in actual_records
    }

    if len(actual_records) != len(remote_paths):
        raise ValueError(
            "Binary reader inventory count mismatch."
        )

    if len(actual_records) != len(actual_paths):
        raise ValueError(
            "Duplicate actual file paths."
        )

    if actual_paths != expected_paths:
        raise ValueError(
            "Binary reader inventory paths mismatch."
        )

    return actual_records


# 6. Reconcile expected and actual inventories.


def reconcile_volume(
    spark: Any,
    dbutils: Any,
    volume_path: str,
    manifest_filename: str,
) -> ReconciliationResult:

    from pyspark.sql import functions as F  # pyright: ignore[reportMissingImports]

    manifest = load_manifest(
        spark,
        volume_path,
        manifest_filename,
    )

    expected_records = validate_manifest(
        manifest,
        volume_path,
    )

    sources = {
        record["source"]
        for record in expected_records
    }

    remote_paths = discover_source_files(
        dbutils,
        volume_path,
        sources,
    )

    actual_records = calculate_actual_inventory(
        spark,
        remote_paths,
        volume_path,
    )

    expected_df = spark.createDataFrame(
        expected_records,
        schema="""
            source STRING,
            relative_path STRING,
            expected_size_bytes LONG,
            expected_sha256 STRING,
            transfer_status STRING
        """,
    )

    actual_df = spark.createDataFrame(
        actual_records,
        schema="""
            relative_path STRING,
            actual_size_bytes LONG,
            actual_sha256 STRING
        """,
    )

    verification_timestamp = datetime.now(
        timezone.utc
    ).isoformat()

    joined_df = (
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
            F.lit(verification_timestamp),
        )
        .withColumn(
            "manifest_filename",
            F.lit(manifest_filename),
        )
    )

    reconciliation_records = joined_df.collect()

    reconciliation_df = spark.createDataFrame(
        reconciliation_records,
        joined_df.schema,
    )

    # 7. Produce source-level reporting.

    source_summary_df = (
        reconciliation_df
        .groupBy("source")
        .agg(
            F.count("expected_sha256").alias(
                "expected_files"
            ),
            F.count("actual_size_bytes").alias(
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
            F.coalesce(
                F.sum("expected_size_bytes"),
                F.lit(0),
            ).alias("expected_bytes"),
            F.coalesce(
                F.sum("actual_size_bytes"),
                F.lit(0),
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

    status_summary_df = (
        reconciliation_df
        .groupBy("verification_status")
        .count()
        .orderBy("verification_status")
    )

    # 8. Calculate final reconciliation metrics.

    expected_count = len(expected_records)
    actual_count = len(actual_records)

    verified_count = sum(
        row["verification_status"] == "verified"
        for row in reconciliation_records
    )

    failed_count = (
        len(reconciliation_records) - verified_count
    )

    expected_bytes = manifest["total_bytes"]

    actual_bytes = sum(
        record["actual_size_bytes"]
        for record in actual_records
    )

    passed = (
        failed_count == 0
        and verified_count == expected_count
        and actual_count == expected_count
        and actual_bytes == expected_bytes
    )

    summary = {
        "manifest_filename": manifest_filename,
        "volume_path": volume_path,
        "verified_at_utc": verification_timestamp,
        "expected_files": expected_count,
        "actual_files": actual_count,
        "verified_files": verified_count,
        "failed_files": failed_count,
        "expected_bytes": expected_bytes,
        "actual_bytes": actual_bytes,
        "verification_pct": (
            verified_count / expected_count * 100
        ),
        "status": "passed" if passed else "failed",
    }

    return ReconciliationResult(
        reconciliation_df=reconciliation_df,
        source_summary_df=source_summary_df,
        status_summary_df=status_summary_df,
        summary=summary,
        passed=passed,
    )


# 9. Enforce the data quality gate.


def require_verified(
    result: ReconciliationResult,
) -> None:

    if not result.passed:
        raise RuntimeError(
            "Raw volume reconciliation failed. "
            "Bronze ingestion must not proceed."
        )


# 10. Print the reconciliation report.


def print_reconciliation_summary(
    result: ReconciliationResult,
) -> None:

    summary = result.summary

    print("=" * 60)
    print("GREENGRID RAW VOLUME RECONCILIATION")
    print("=" * 60)

    print(f"Manifest: {summary['manifest_filename']}")
    print(f"Expected files: {summary['expected_files']}")
    print(f"Actual files: {summary['actual_files']}")
    print(f"Verified files: {summary['verified_files']}")
    print(f"Failed files: {summary['failed_files']}")
    print(f"Expected bytes: {summary['expected_bytes']}")
    print(f"Actual bytes: {summary['actual_bytes']}")

    print(
        f"Verification coverage: "
        f"{summary['verification_pct']:.4f}%"
    )

    print("-" * 60)

    if result.passed:
        print("RECONCILIATION PASSED")
        print("All expected files independently verified.")

    else:
        print("RECONCILIATION FAILED")
        print("Bronze ingestion must not proceed.")

    print("=" * 60)