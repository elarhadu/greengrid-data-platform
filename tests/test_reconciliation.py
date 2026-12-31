import hashlib

from copy import deepcopy
from typing import Any

import pytest

from greengrid.storage.reconciliation import (
    PRODUCTION_VOLUME,
    TEST_VOLUME,
    ReconciliationResult,
    validate_volume_path,
    validate_manifest_filename,
    validate_manifest,
    normalize_remote_path,
    is_nonnegative_integer,
    require_verified,
)


@pytest.fixture
def manifest() -> dict[str, Any]:

    content = b"GreenGrid test file"

    return {
        "created_at_utc": "2026-12-31T00:00:00+00:00",
        "destination_volume": PRODUCTION_VOLUME,
        "file_count": 1,
        "total_bytes": len(content),
        "files": [
            {
                "source": "repd",
                "relative_path": "repd/test.csv",
                "size_bytes": len(content),
                "sha256": hashlib.sha256(
                    content
                ).hexdigest(),
                "status": "uploaded_unverified",
            },
        ],
    }


# 1. Volume configuration.


@pytest.mark.parametrize(
    "volume",
    [
        PRODUCTION_VOLUME,
        TEST_VOLUME,
        f"{TEST_VOLUME}/run_001",
        f"{TEST_VOLUME}/run_001/checksum_test",
    ],
)
def test_valid_volume(volume):

    validate_volume_path(volume)


@pytest.mark.parametrize(
    "volume",
    [
        "",
        "/tmp",
        "/Volumes/other/raw/files",
        f"{PRODUCTION_VOLUME}/test",
        f"{TEST_VOLUME}/../source_files",
        f"{TEST_VOLUME}/./test",
        f"{TEST_VOLUME}/",
    ],
)
def test_invalid_volume(volume):

    with pytest.raises(
        ValueError,
        match="Invalid reconciliation volume path",
    ):
        validate_volume_path(volume)


# 2. Manifest filename validation.


@pytest.mark.parametrize(
    "filename",
    [
        "manifest_20261231T002121962554Z.json",
        "manifest_test.json",
        "manifest_checksum-test.json",
    ],
)
def test_valid_manifest_filename(filename):

    validate_manifest_filename(filename)


@pytest.mark.parametrize(
    "filename",
    [
        "",
        "data.json",
        "manifest_.json",
        "manifest_test.csv",
        "../manifest_test.json",
        "manifest_test/file.json",
        "manifest_test\\file.json",
    ],
)
def test_invalid_manifest_filename(filename):

    with pytest.raises(
        ValueError,
        match="Invalid manifest filename",
    ):
        validate_manifest_filename(filename)


# 3. Remote path normalization.


@pytest.mark.parametrize(
    "prefix",
    ["", "dbfs:"],
)
def test_normalize_remote_path(prefix):

    path = (
        f"{prefix}{PRODUCTION_VOLUME}"
        "/repd/test.csv"
    )

    assert normalize_remote_path(
        path,
        PRODUCTION_VOLUME,
    ) == "repd/test.csv"


def test_remote_file_outside_volume():

    with pytest.raises(
        ValueError,
        match="File outside reconciliation volume",
    ):
        normalize_remote_path(
            f"{TEST_VOLUME}/repd/test.csv",
            PRODUCTION_VOLUME,
        )


def test_empty_relative_path():

    with pytest.raises(
        ValueError,
        match="Empty relative file path",
    ):
        normalize_remote_path(
            f"{PRODUCTION_VOLUME}/",
            PRODUCTION_VOLUME,
        )


# 4. Integer validation.


@pytest.mark.parametrize(
    "value",
    [0, 1, 100, 2**63 - 1],
)
def test_valid_nonnegative_integer(value):

    assert is_nonnegative_integer(value)


@pytest.mark.parametrize(
    "value",
    [
        -1,
        True,
        False,
        None,
        1.5,
        "100",
        2**63,
    ],
)
def test_invalid_nonnegative_integer(value):

    assert not is_nonnegative_integer(value)


# 5. Valid manifest.


def test_valid_manifest(manifest):

    records = validate_manifest(
        manifest,
        PRODUCTION_VOLUME,
    )

    assert len(records) == 1

    record = records[0]

    assert record["source"] == "repd"

    assert record["relative_path"] == "repd/test.csv"

    assert record["expected_size_bytes"] == (
        manifest["total_bytes"]
    )

    assert record["expected_sha256"] == (
        manifest["files"][0]["sha256"]
    )


def test_transfer_uncertain_status(manifest):

    manifest["files"][0]["status"] = (
        "transfer_uncertain"
    )

    records = validate_manifest(
        manifest,
        PRODUCTION_VOLUME,
    )

    assert records[0]["transfer_status"] == (
        "transfer_uncertain"
    )


def test_valid_empty_file(manifest):

    manifest["files"][0]["size_bytes"] = 0

    manifest["files"][0]["sha256"] = (
        hashlib.sha256(b"").hexdigest()
    )

    manifest["total_bytes"] = 0

    records = validate_manifest(
        manifest,
        PRODUCTION_VOLUME,
    )

    assert records[0]["expected_size_bytes"] == 0


# 6. Invalid manifest headers.


@pytest.mark.parametrize(
    "payload",
    [None, [], "manifest", 123],
)
def test_invalid_manifest_type(payload):

    with pytest.raises(
        ValueError,
        match="Manifest must be a JSON object",
    ):
        validate_manifest(
            payload,
            PRODUCTION_VOLUME,
        )


@pytest.mark.parametrize(
    "field,value,message",
    [
        (
            "destination_volume",
            TEST_VOLUME,
            "destination volume mismatch",
        ),
        (
            "created_at_utc",
            None,
            "timestamp is missing",
        ),
        (
            "created_at_utc",
            "invalid",
            "Invalid manifest creation timestamp",
        ),
        (
            "created_at_utc",
            "2026-12-31T00:00:00",
            "timestamp must be UTC",
        ),
        (
            "created_at_utc",
            "2026-12-31T00:00:00+01:00",
            "timestamp must be UTC",
        ),
        (
            "file_count",
            0,
            "file count must be positive",
        ),
        (
            "file_count",
            -1,
            "file count must be positive",
        ),
        (
            "file_count",
            True,
            "file count must be positive",
        ),
        (
            "file_count",
            2,
            "declared file count mismatch",
        ),
        (
            "total_bytes",
            -1,
            "Invalid manifest total bytes",
        ),
        (
            "total_bytes",
            999,
            "Manifest total bytes mismatch",
        ),
        (
            "files",
            [],
            "file inventory is empty or invalid",
        ),
        (
            "files",
            None,
            "file inventory is empty or invalid",
        ),
    ],
)
def test_invalid_manifest_header(
    manifest,
    field,
    value,
    message,
):

    manifest[field] = value

    with pytest.raises(
        ValueError,
        match=message,
    ):
        validate_manifest(
            manifest,
            PRODUCTION_VOLUME,
        )


# 7. Invalid manifest file records.


@pytest.mark.parametrize(
    "field,value,message",
    [
        (
            "source",
            "unknown",
            "Invalid manifest source",
        ),
        (
            "source",
            None,
            "Invalid manifest source",
        ),
        (
            "relative_path",
            "../test.csv",
            "Invalid relative file path",
        ),
        (
            "relative_path",
            "repd/..",
            "Invalid relative file path",
        ),
        (
            "relative_path",
            "repd/nested/test.csv",
            "Invalid relative file path",
        ),
        (
            "relative_path",
            "prices/test.csv",
            "Invalid relative file path",
        ),
        (
            "relative_path",
            None,
            "Invalid relative file path",
        ),
        (
            "size_bytes",
            -1,
            "Invalid file size",
        ),
        (
            "size_bytes",
            True,
            "Invalid file size",
        ),
        (
            "size_bytes",
            "18",
            "Invalid file size",
        ),
        (
            "sha256",
            "invalid",
            "Invalid SHA-256 checksum",
        ),
        (
            "sha256",
            "Z" * 64,
            "Invalid SHA-256 checksum",
        ),
        (
            "sha256",
            None,
            "Invalid SHA-256 checksum",
        ),
        (
            "status",
            "verified",
            "Invalid transfer status",
        ),
        (
            "status",
            None,
            "Invalid transfer status",
        ),
    ],
)
def test_invalid_manifest_record(
    manifest,
    field,
    value,
    message,
):

    manifest["files"][0][field] = value

    with pytest.raises(
        ValueError,
        match=message,
    ):
        validate_manifest(
            manifest,
            PRODUCTION_VOLUME,
        )


def test_duplicate_manifest_paths(manifest):

    duplicate = deepcopy(
        manifest["files"][0]
    )

    manifest["files"].append(duplicate)

    manifest["file_count"] = 2

    manifest["total_bytes"] *= 2

    with pytest.raises(
        ValueError,
        match="Duplicate manifest destination path",
    ):
        validate_manifest(
            manifest,
            PRODUCTION_VOLUME,
        )


def test_invalid_file_record_type(manifest):

    manifest["files"] = ["invalid"]

    with pytest.raises(
        ValueError,
        match="Invalid manifest file record",
    ):
        validate_manifest(
            manifest,
            PRODUCTION_VOLUME,
        )


# 8. Reconciliation quality gate.


def test_quality_gate_passes():

    result = ReconciliationResult(
        reconciliation_df=None,
        source_summary_df=None,
        status_summary_df=None,
        summary={"status": "passed"},
        passed=True,
    )

    require_verified(result)


def test_quality_gate_rejects_failed_reconciliation():

    result = ReconciliationResult(
        reconciliation_df=None,
        source_summary_df=None,
        status_summary_df=None,
        summary={"status": "failed"},
        passed=False,
    )

    with pytest.raises(
        RuntimeError,
        match="Bronze ingestion must not proceed",
    ):
        require_verified(result)