import re

from typing import Any


VOLUME_PATH = "/Volumes/greengrid/raw/source_files"

RUNS_TABLE = (
    "greengrid.monitoring.reconciliation_runs"
)

FILES_TABLE = (
    "greengrid.monitoring.reconciliation_files"
)

EXPECTED_SOURCES = {
    "repd",
    "elexon",
    "prices",
    "weather",
    "weather_reference",
}

JSON_SOURCES = {
    "elexon",
    "prices",
    "weather",
}


def load_verified_json_batches(
    spark: Any,
    audit_batch_id: str,
    source: str,
    expected_batches: int,
) -> Any:

    from pyspark.sql import functions as F  # pyright: ignore[reportMissingImports]

    if source not in JSON_SOURCES:

        raise ValueError(
            f"Unsupported JSON source: {source}"
        )

    # 1. Validate production reconciliation results.

    runs = (
        spark.table(RUNS_TABLE)
        .filter(
            F.col("batch_id") == audit_batch_id
        )
        .collect()
    )

    if (
        len(runs) != len(EXPECTED_SOURCES)
        or {
            row["source"]
            for row in runs
        } != EXPECTED_SOURCES
        or any(
            row["status"] != "passed"
            or row["volume_path"] != VOLUME_PATH
            or row["failed_files"] != 0
            or row["verified_files"]
            != row["expected_files"]
            or row["actual_files"]
            != row["expected_files"]
            or row["expected_bytes"]
            != row["actual_bytes"]
            for row in runs
        )
    ):

        raise RuntimeError(
            "Production reconciliation gate failed."
        )

    source_run = next(
        row
        for row in runs
        if row["source"] == source
    )

    audit_run_id = source_run["run_id"]

    # 2. Load the verified file inventory.

    audit_files = (
        spark.table(FILES_TABLE)
        .filter(
            (F.col("batch_id") == audit_batch_id)
            & (F.col("run_id") == audit_run_id)
        )
        .collect()
    )

    expected_file_count = expected_batches * 2

    if (
        len(audit_files) != expected_file_count
        or len(audit_files)
        != source_run["verified_files"]
    ):

        raise ValueError(
            "Unexpected verified file inventory count."
        )

    inventory = {}

    for row in audit_files:

        relative_path = row["relative_path"]

        if (
            row["source"] != source
            or not re.fullmatch(
                rf"{re.escape(source)}/"
                r"[A-Za-z0-9_.-]+\.json",
                relative_path,
            )
            or row["verification_status"] != "verified"
            or row["actual_sha256"]
            != row["expected_sha256"]
            or row["actual_size_bytes"]
            != row["expected_size_bytes"]
            or row["actual_sha256"] is None
            or row["actual_size_bytes"] is None
        ):

            raise ValueError(
                f"Invalid audit record: {relative_path}"
            )

        if relative_path in inventory:

            raise ValueError(
                f"Duplicate audited path: {relative_path}"
            )

        inventory[relative_path] = {
            "relative_path": relative_path,
            "expected_size_bytes": (
                row["expected_size_bytes"]
            ),
            "expected_sha256": row["expected_sha256"],
        }

    # 3. Validate data and metadata file pairing.

    data_paths = {
        path
        for path in inventory
        if not path.endswith(".metadata.json")
    }

    metadata_paths = {
        path
        for path in inventory
        if path.endswith(".metadata.json")
    }

    expected_metadata = {
        path.removesuffix(".json") + ".metadata.json"
        for path in data_paths
    }

    if (
        len(data_paths) != expected_batches
        or metadata_paths != expected_metadata
    ):

        raise ValueError(
            "Data and metadata file pairing failed."
        )

    print(
        f"Verified {source} inventory: "
        f"{len(data_paths)} data files, "
        f"{len(metadata_paths)} metadata files"
    )

    expected_df = spark.createDataFrame(
        list(inventory.values()),
        schema="""
            relative_path STRING,
            expected_size_bytes LONG,
            expected_sha256 STRING
        """,
    )

    # 4. Read the verified files using distributed Spark.

    remote_paths = [
        f"{VOLUME_PATH}/{path}"
        for path in sorted(inventory)
    ]

    actual_df = (
        spark.read
        .format("binaryFile")
        .load(remote_paths)
        .select(
            F.regexp_replace(
                F.col("path"),
                r"^(dbfs:)?"
                + re.escape(VOLUME_PATH)
                + "/",
                "",
            ).alias("relative_path"),
            F.col("length").alias(
                "actual_size_bytes"
            ),
            F.col("content"),
        )
    )

    # 5. Revalidate content at the point of consumption.

    verified_df = (
        expected_df
        .join(
            actual_df,
            on="relative_path",
            how="left",
        )
        .withColumn(
            "verified_text",
            F.when(
                (
                    F.col("actual_size_bytes")
                    == F.col("expected_size_bytes")
                )
                & (
                    F.length("content")
                    == F.col("expected_size_bytes")
                )
                & (
                    F.sha2("content", 256)
                    == F.col("expected_sha256")
                ),
                F.decode(
                    F.col("content"),
                    "UTF-8",
                ),
            ).otherwise(
                F.raise_error(
                    F.concat(
                        F.lit(
                            "File integrity changed: "
                        ),
                        F.col("relative_path"),
                    )
                ).cast("string")
            ),
        )
        .select(
            "relative_path",
            "expected_size_bytes",
            "expected_sha256",
            "verified_text",
        )
    )

    # 6. Separate payloads and metadata.

    data_df = (
        verified_df
        .filter(
            ~F.col("relative_path").endswith(
                ".metadata.json"
            )
        )
        .select(
            F.col("relative_path").alias(
                "source_file"
            ),
            F.col("expected_sha256").alias(
                "source_sha256"
            ),
            F.col("expected_size_bytes").alias(
                "source_size_bytes"
            ),
            F.col("verified_text").alias(
                "payload_text"
            ),
        )
    )

    metadata_df = (
        verified_df
        .filter(
            F.col("relative_path").endswith(
                ".metadata.json"
            )
        )
        .select(
            F.regexp_replace(
                "relative_path",
                r"\.metadata\.json$",
                ".json",
            ).alias("source_file"),
            F.col("expected_sha256").alias(
                "source_metadata_sha256"
            ),
            F.col("verified_text").alias(
                "metadata_text"
            ),
        )
    )

    # 7. Pair each data batch with its metadata.

    paired_df = (
        data_df
        .join(
            metadata_df,
            on="source_file",
            how="inner",
        )
        .withColumn(
            "audit_batch_id",
            F.lit(audit_batch_id),
        )
        .withColumn(
            "audit_run_id",
            F.lit(audit_run_id),
        )
    )

    return paired_df