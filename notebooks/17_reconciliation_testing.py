# Databricks notebook source
# pyright: reportUndefinedVariable=false, reportMissingImports=false

# COMMAND ----------

# MAGIC %md
# MAGIC # GreenGrid Reconciliation Integration Tests
# MAGIC
# MAGIC Test the reconciliation engine against deliberately
# MAGIC introduced storage and data integrity failures.
# MAGIC
# MAGIC All test files are isolated from production data.

# COMMAND ----------

import sys
import json
import hashlib

from pathlib import Path
from uuid import uuid4
from datetime import datetime, timezone
from typing import Any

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
    TEST_VOLUME,
    reconcile_volume,
    require_verified,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Initialise the isolated test environment

# COMMAND ----------

RUN_ID = f"run_{uuid4().hex}"

RUN_VOLUME = f"{TEST_VOLUME}/{RUN_ID}"

MANIFEST_FILENAME = "manifest_test.json"

dbutils.fs.mkdirs(RUN_VOLUME)

test_results: list[dict[str, Any]] = []

print(f"Test run: {RUN_ID}")
print(f"Test location: {RUN_VOLUME}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Define test utilities

# COMMAND ----------

def write_test_file(
    volume: str,
    relative_path: str,
    content: str,
) -> None:

    file_path = f"{volume}/{relative_path}"

    parent_directory = file_path.rsplit(
        "/",
        1,
    )[0]

    dbutils.fs.mkdirs(parent_directory)

    success = dbutils.fs.put(
        file_path,
        content,
        False,
    )

    if not success:
        raise RuntimeError(
            f"Failed to create test file: {file_path}"
        )


def build_manifest(
    volume: str,
    expected_files: dict[str, str],
) -> dict[str, Any]:

    records = []

    for relative_path, content in expected_files.items():

        content_bytes = content.encode("utf-8")

        records.append({
            "source": relative_path.split("/")[0],
            "relative_path": relative_path,
            "size_bytes": len(content_bytes),
            "sha256": hashlib.sha256(
                content_bytes
            ).hexdigest(),
            "status": "uploaded_unverified",
        })

    return {
        "created_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
        "destination_volume": volume,
        "file_count": len(records),
        "total_bytes": sum(
            record["size_bytes"]
            for record in records
        ),
        "files": records,
    }


def write_manifest(
    volume: str,
    manifest: dict[str, Any],
) -> None:

    write_test_file(
        volume,
        f"_manifests/{MANIFEST_FILENAME}",
        json.dumps(
            manifest,
            indent=2,
        ),
    )


def record_pass(
    name: str,
    details: str,
) -> None:

    test_results.append({
        "test_name": name,
        "status": "passed",
        "details": details,
    })

    print(f"[PASS] {name}: {details}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Define the reconciliation test runner

# COMMAND ----------

def run_reconciliation_test(
    name: str,
    expected_files: dict[str, str],
    actual_files: dict[str, str],
    expected_statuses: dict[str, str],
    expected_pass: bool,
) -> None:

    case_volume = f"{RUN_VOLUME}/{name}"

    dbutils.fs.mkdirs(case_volume)

    manifest = build_manifest(
        case_volume,
        expected_files,
    )

    write_manifest(
        case_volume,
        manifest,
    )

    for path, content in actual_files.items():

        write_test_file(
            case_volume,
            path,
            content,
        )

    result = reconcile_volume(
        spark=spark,
        dbutils=dbutils,
        volume_path=case_volume,
        manifest_filename=MANIFEST_FILENAME,
    )

    observed_statuses = {
        row["relative_path"]: row["verification_status"]
        for row in (
            result.reconciliation_df
            .select(
                "relative_path",
                "verification_status",
            )
            .collect()
        )
    }

    assert observed_statuses == expected_statuses, (
        f"{name}: Unexpected verification statuses. "
        f"Expected {expected_statuses}, "
        f"received {observed_statuses}"
    )

    assert result.passed == expected_pass

    assert (
        result.summary["expected_files"]
        == len(expected_files)
    )

    assert (
        result.summary["actual_files"]
        == len(actual_files)
    )

    assert (
        result.summary["expected_bytes"]
        == sum(
            len(content.encode("utf-8"))
            for content in expected_files.values()
        )
    )

    assert (
        result.summary["actual_bytes"]
        == sum(
            len(content.encode("utf-8"))
            for content in actual_files.values()
        )
    )

    expected_verified = sum(
        status == "verified"
        for status in expected_statuses.values()
    )

    expected_failed = (
        len(expected_statuses) - expected_verified
    )

    assert (
        result.summary["verified_files"]
        == expected_verified
    )

    assert (
        result.summary["failed_files"]
        == expected_failed
    )

    if expected_pass:

        require_verified(result)

    else:

        try:
            require_verified(result)

        except RuntimeError as exc:

            assert (
                "Bronze ingestion must not proceed"
                in str(exc)
            )

        else:
            raise AssertionError(
                "Quality gate failed to reject "
                "an invalid reconciliation."
            )

    record_pass(
        name,
        str(observed_statuses),
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Positive and negative reconciliation tests

# COMMAND ----------

# Test 1: Valid files.

run_reconciliation_test(
    name="valid_files",
    expected_files={
        "repd/test.csv": "alpha",
        "prices/test.json": "bravo",
    },
    actual_files={
        "repd/test.csv": "alpha",
        "prices/test.json": "bravo",
    },
    expected_statuses={
        "repd/test.csv": "verified",
        "prices/test.json": "verified",
    },
    expected_pass=True,
)

# COMMAND ----------

# Test 2: Missing remote file.

run_reconciliation_test(
    name="missing_remote_file",
    expected_files={
        "repd/first.csv": "alpha",
        "repd/second.csv": "bravo",
    },
    actual_files={
        "repd/first.csv": "alpha",
    },
    expected_statuses={
        "repd/first.csv": "verified",
        "repd/second.csv": "missing_remote_file",
    },
    expected_pass=False,
)

# COMMAND ----------

# Test 3: Missing source directory.

run_reconciliation_test(
    name="missing_source_directory",
    expected_files={
        "repd/test.csv": "alpha",
    },
    actual_files={},
    expected_statuses={
        "repd/test.csv": "missing_remote_file",
    },
    expected_pass=False,
)

# COMMAND ----------

# Test 4: Unexpected remote file.

run_reconciliation_test(
    name="unexpected_remote_file",
    expected_files={
        "repd/test.csv": "alpha",
    },
    actual_files={
        "repd/test.csv": "alpha",
        "repd/unexpected.csv": "bravo",
    },
    expected_statuses={
        "repd/test.csv": "verified",
        "repd/unexpected.csv": "unexpected_remote_file",
    },
    expected_pass=False,
)

# COMMAND ----------

# Test 5: File size mismatch.

run_reconciliation_test(
    name="size_mismatch",
    expected_files={
        "repd/test.csv": "alpha",
    },
    actual_files={
        "repd/test.csv": "alpha extra",
    },
    expected_statuses={
        "repd/test.csv": "size_mismatch",
    },
    expected_pass=False,
)

# COMMAND ----------

# Test 6: Same file size, different content.

run_reconciliation_test(
    name="checksum_mismatch",
    expected_files={
        "repd/test.csv": "alpha",
    },
    actual_files={
        "repd/test.csv": "bravo",
    },
    expected_statuses={
        "repd/test.csv": "checksum_mismatch",
    },
    expected_pass=False,
)

# COMMAND ----------

# Test 7: Multiple simultaneous failures.

run_reconciliation_test(
    name="multiple_failures",
    expected_files={
        "repd/valid.csv": "alpha",
        "repd/missing.csv": "bravo",
        "repd/size.csv": "alpha",
        "repd/checksum.csv": "alpha",
    },
    actual_files={
        "repd/valid.csv": "alpha",
        "repd/size.csv": "alpha extra",
        "repd/checksum.csv": "bravo",
        "repd/unexpected.csv": "charlie",
    },
    expected_statuses={
        "repd/valid.csv": "verified",
        "repd/missing.csv": "missing_remote_file",
        "repd/size.csv": "size_mismatch",
        "repd/checksum.csv": "checksum_mismatch",
        "repd/unexpected.csv": "unexpected_remote_file",
    },
    expected_pass=False,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Invalid manifest tests

# COMMAND ----------

def run_invalid_manifest_test(
    name: str,
    expected_error: str,
) -> None:

    case_volume = f"{RUN_VOLUME}/{name}"

    dbutils.fs.mkdirs(case_volume)

    manifest = build_manifest(
        case_volume,
        {"repd/test.csv": "alpha"},
    )

    if name == "duplicate_manifest_entries":

        manifest["files"].append(
            manifest["files"][0].copy()
        )

        manifest["file_count"] = 2

        manifest["total_bytes"] *= 2

    elif name == "invalid_manifest_totals":

        manifest["total_bytes"] += 100

    elif name == "invalid_manifest_destination":

        manifest["destination_volume"] = (
            "/Volumes/invalid/raw/files"
        )

    else:
        raise ValueError(
            f"Unknown test scenario: {name}"
        )

    write_manifest(
        case_volume,
        manifest,
    )

    try:

        reconcile_volume(
            spark=spark,
            dbutils=dbutils,
            volume_path=case_volume,
            manifest_filename=MANIFEST_FILENAME,
        )

    except ValueError as exc:

        assert expected_error in str(exc), (
            f"Unexpected validation error: {exc}"
        )

        record_pass(
            name,
            str(exc),
        )

    else:

        raise AssertionError(
            f"{name}: Invalid manifest was accepted."
        )

# COMMAND ----------

# Test 8: Duplicate manifest entries.

run_invalid_manifest_test(
    name="duplicate_manifest_entries",
    expected_error="Duplicate manifest destination path",
)

# COMMAND ----------

# Test 9: Incorrect manifest byte totals.

run_invalid_manifest_test(
    name="invalid_manifest_totals",
    expected_error="Manifest total bytes mismatch",
)

# COMMAND ----------

# Test 10: Incorrect destination volume.

run_invalid_manifest_test(
    name="invalid_manifest_destination",
    expected_error="Manifest destination volume mismatch",
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Final integration test results

# COMMAND ----------

EXPECTED_TESTS = 10

passed_tests = sum(
    record["status"] == "passed"
    for record in test_results
)

results_df = spark.createDataFrame(
    test_results,
    schema="""
        test_name STRING,
        status STRING,
        details STRING
    """,
)

display(results_df)

print("=" * 65)
print("GREENGRID RECONCILIATION INTEGRATION TESTS")
print("=" * 65)

for record in test_results:

    print(
        f"[PASS] {record['test_name']}"
    )

print("-" * 65)

print(
    f"Tests passed: {passed_tests}/{EXPECTED_TESTS}"
)

assert passed_tests == EXPECTED_TESTS

print("ALL RECONCILIATION INTEGRATION TESTS PASSED")

print("=" * 65)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Clean up the isolated test files

# COMMAND ----------

if (
    passed_tests == EXPECTED_TESTS
    and RUN_VOLUME == f"{TEST_VOLUME}/{RUN_ID}"
    and RUN_ID.startswith("run_")
):

    removed = dbutils.fs.rm(
        RUN_VOLUME,
        True,
    )

    if not removed:

        raise RuntimeError(
            "Unable to remove temporary test files."
        )

    print("Temporary test files removed successfully.")

else:

    raise RuntimeError(
        "Test cleanup safety check failed."
    )