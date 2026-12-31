
"""Tests for GreenGrid bulk Unity Catalog transfers."""

import json
import subprocess

from dataclasses import replace
from pathlib import Path
from unittest.mock import Mock

import pytest

from greengrid.storage import bulk_upload as bu
from greengrid.storage.volume_upload import (
    DEFAULT_PROFILE,
    DEFAULT_VOLUME,
    build_upload_file,
    calculate_sha256,
)


# ============================================================
# Fixtures
# ============================================================


@pytest.fixture
def upload_entries(tmp_path):
    """Create representative files for all five sources."""

    entries = []

    for source in bu.SOURCES:
        directory = tmp_path / "local" / source
        directory.mkdir(parents=True)

        path = directory / f"{source}_example.json"
        path.write_bytes(
            f'{{"source": "{source}"}}'.encode("utf-8")
        )

        entries.append(
            build_upload_file(path, source)
        )

    return entries


@pytest.fixture
def repd_entry(upload_entries):
    return next(
        entry
        for entry in upload_entries
        if entry.source == "repd"
    )


# ============================================================
# Source selection tests
# ============================================================


def test_select_all_entries(upload_entries):
    selected = bu.select_entries(upload_entries, "all")

    assert selected == upload_entries


def test_select_all_returns_new_list(upload_entries):
    selected = bu.select_entries(upload_entries)

    assert selected is not upload_entries


@pytest.mark.parametrize("source", bu.SOURCES)
def test_select_individual_source(upload_entries, source):
    selected = bu.select_entries(
        upload_entries,
        source,
    )

    assert len(selected) == 1
    assert selected[0].source == source


def test_select_unsupported_source(upload_entries):
    with pytest.raises(
        ValueError,
        match="Unsupported source",
    ):
        bu.select_entries(upload_entries, "unknown")


def test_select_missing_source(repd_entry):
    with pytest.raises(
        ValueError,
        match="No upload files found",
    ):
        bu.select_entries([repd_entry], "weather")


def test_select_empty_inventory():
    assert bu.select_entries([], "all") == []


# ============================================================
# Concurrency validation tests
# ============================================================


@pytest.mark.parametrize(
    "concurrency",
    [1, 2, 4, 8, 16],
)
def test_valid_concurrency(concurrency):
    bu.validate_concurrency(concurrency)


@pytest.mark.parametrize(
    "concurrency",
    [0, -1, 17, 100, True, False, 2.5, "8", None],
)
def test_invalid_concurrency(concurrency):
    with pytest.raises(
        ValueError,
        match="Concurrency must be an integer",
    ):
        bu.validate_concurrency(concurrency)


def test_default_concurrency():
    assert bu.DEFAULT_CONCURRENCY == 8


# ============================================================
# File staging tests
# ============================================================


def test_stage_all_files(tmp_path, upload_entries):
    staging = tmp_path / "staging"

    paths = bu.stage_files(
        upload_entries,
        staging,
    )

    assert len(paths) == len(upload_entries)

    for entry in upload_entries:
        assert (
            staging / entry.relative_path
        ).is_file()


def test_stage_preserves_file_content(
    tmp_path,
    upload_entries,
):
    staging = tmp_path / "staging"

    bu.stage_files(upload_entries, staging)

    for entry in upload_entries:
        staged = staging / entry.relative_path

        assert staged.read_bytes() == (
            entry.local_path.read_bytes()
        )


def test_stage_preserves_checksums(
    tmp_path,
    upload_entries,
):
    staging = tmp_path / "staging"

    bu.stage_files(upload_entries, staging)

    for entry in upload_entries:
        staged = staging / entry.relative_path

        assert calculate_sha256(staged) == entry.sha256


def test_stage_preserves_file_sizes(
    tmp_path,
    upload_entries,
):
    staging = tmp_path / "staging"

    bu.stage_files(upload_entries, staging)

    for entry in upload_entries:
        staged = staging / entry.relative_path

        assert staged.stat().st_size == entry.size_bytes


def test_stage_does_not_modify_original(
    tmp_path,
    repd_entry,
):
    original = repd_entry.local_path.read_bytes()

    bu.stage_files(
        [repd_entry],
        tmp_path / "staging",
    )

    assert repd_entry.local_path.read_bytes() == original


def test_stage_only_selected_source(
    tmp_path,
    repd_entry,
):
    staging = tmp_path / "staging"

    bu.stage_files([repd_entry], staging)

    assert {path.name for path in staging.iterdir()} == {
        "repd"
    }


def test_stage_empty_inventory(tmp_path):
    assert bu.stage_files(
        [],
        tmp_path / "staging",
    ) == []


def test_stage_missing_local_file(
    tmp_path,
    repd_entry,
):
    repd_entry.local_path.unlink()

    with pytest.raises(FileNotFoundError):
        bu.stage_files(
            [repd_entry],
            tmp_path / "staging",
        )


def test_stage_detects_size_mismatch(
    tmp_path,
    repd_entry,
):
    repd_entry.local_path.write_bytes(b"changed")

    with pytest.raises(
        ValueError,
        match="Staged file size mismatch",
    ):
        bu.stage_files(
            [repd_entry],
            tmp_path / "staging",
        )


def test_stage_detects_checksum_mismatch(
    tmp_path,
    repd_entry,
):
    repd_entry.local_path.write_bytes(
        b"x" * repd_entry.size_bytes
    )

    with pytest.raises(
        ValueError,
        match="Staged checksum mismatch",
    ):
        bu.stage_files(
            [repd_entry],
            tmp_path / "staging",
        )


@pytest.mark.parametrize(
    "relative_path",
    [
        "/tmp/example.json",
        "../example.json",
        "repd/../example.json",
        "repd/nested/example.json",
        "weather/example.json",
        "example.json",
    ],
)
def test_stage_rejects_invalid_relative_paths(
    tmp_path,
    repd_entry,
    relative_path,
):
    entry = replace(
        repd_entry,
        relative_path=relative_path,
    )

    with pytest.raises(
        ValueError,
        match="Invalid relative path",
    ):
        bu.stage_files(
            [entry],
            tmp_path / "staging",
        )


def test_stage_rejects_unknown_source(
    tmp_path,
    repd_entry,
):
    entry = replace(
        repd_entry,
        source="unknown",
        relative_path="unknown/example.json",
    )

    with pytest.raises(
        ValueError,
        match="Invalid relative path",
    ):
        bu.stage_files(
            [entry],
            tmp_path / "staging",
        )


def test_stage_rejects_duplicate_destinations(
    tmp_path,
    repd_entry,
):
    with pytest.raises(
        ValueError,
        match="Duplicate staging destination",
    ):
        bu.stage_files(
            [repd_entry, repd_entry],
            tmp_path / "staging",
        )


def test_stage_does_not_overwrite_existing_file(
    tmp_path,
    repd_entry,
):
    staging = tmp_path / "staging"
    destination = staging / repd_entry.relative_path

    destination.parent.mkdir(parents=True)
    destination.write_bytes(b"existing")

    with pytest.raises(FileExistsError):
        bu.stage_files([repd_entry], staging)

    assert destination.read_bytes() == b"existing"


# ============================================================
# Recursive source upload tests
# ============================================================


def test_upload_source_creates_remote_directory(
    monkeypatch,
    tmp_path,
    repd_entry,
):
    staging = tmp_path / "staging"
    bu.stage_files([repd_entry], staging)

    mock_cli = Mock(return_value="")
    monkeypatch.setattr(bu, "run_cli", mock_cli)

    bu.upload_source_directory(
        staging,
        "repd",
        DEFAULT_VOLUME,
        DEFAULT_PROFILE,
        8,
    )

    assert mock_cli.call_args_list[0].args == (
        [
            "fs",
            "mkdir",
            "dbfs:/Volumes/greengrid/raw/source_files/repd",
        ],
        DEFAULT_PROFILE,
    )


def test_upload_source_uses_recursive_copy(
    monkeypatch,
    tmp_path,
    repd_entry,
):
    staging = tmp_path / "staging"
    bu.stage_files([repd_entry], staging)

    mock_cli = Mock(return_value="")
    monkeypatch.setattr(bu, "run_cli", mock_cli)

    bu.upload_source_directory(
        staging,
        "repd",
        DEFAULT_VOLUME,
        DEFAULT_PROFILE,
        8,
    )

    command = mock_cli.call_args_list[1].args[0]

    assert command[:2] == ["fs", "cp"]
    assert "--recursive" in command
    assert str(staging / "repd") in command

    assert (
        "dbfs:/Volumes/greengrid/raw/source_files/repd"
        in command
    )


def test_upload_source_propagates_concurrency(
    monkeypatch,
    tmp_path,
    repd_entry,
):
    staging = tmp_path / "staging"
    bu.stage_files([repd_entry], staging)

    mock_cli = Mock(return_value="")
    monkeypatch.setattr(bu, "run_cli", mock_cli)

    bu.upload_source_directory(
        staging,
        "repd",
        DEFAULT_VOLUME,
        DEFAULT_PROFILE,
        4,
    )

    command = mock_cli.call_args_list[1].args[0]

    index = command.index("--concurrency")

    assert command[index + 1] == "4"


def test_upload_source_propagates_profile(
    monkeypatch,
    tmp_path,
    repd_entry,
):
    staging = tmp_path / "staging"
    bu.stage_files([repd_entry], staging)

    mock_cli = Mock(return_value="")
    monkeypatch.setattr(bu, "run_cli", mock_cli)

    bu.upload_source_directory(
        staging,
        "repd",
        DEFAULT_VOLUME,
        "custom-profile",
        8,
    )

    for call in mock_cli.call_args_list:
        assert call.args[1] == "custom-profile"


def test_upload_source_never_overwrites(
    monkeypatch,
    tmp_path,
    repd_entry,
):
    staging = tmp_path / "staging"
    bu.stage_files([repd_entry], staging)

    mock_cli = Mock(return_value="")
    monkeypatch.setattr(bu, "run_cli", mock_cli)

    bu.upload_source_directory(
        staging,
        "repd",
        DEFAULT_VOLUME,
        DEFAULT_PROFILE,
        8,
    )

    for call in mock_cli.call_args_list:
        assert "--overwrite" not in call.args[0]


def test_upload_source_missing_directory(tmp_path):
    with pytest.raises(FileNotFoundError):
        bu.upload_source_directory(
            tmp_path,
            "repd",
            DEFAULT_VOLUME,
            DEFAULT_PROFILE,
            8,
        )


def test_upload_source_unsupported_source(tmp_path):
    with pytest.raises(
        ValueError,
        match="Unsupported source",
    ):
        bu.upload_source_directory(
            tmp_path,
            "unknown",
            DEFAULT_VOLUME,
            DEFAULT_PROFILE,
            8,
        )


def test_upload_source_invalid_concurrency(tmp_path):
    with pytest.raises(
        ValueError,
        match="Concurrency",
    ):
        bu.upload_source_directory(
            tmp_path,
            "repd",
            DEFAULT_VOLUME,
            DEFAULT_PROFILE,
            0,
        )


def test_upload_source_cli_failure(
    monkeypatch,
    tmp_path,
    repd_entry,
):
    staging = tmp_path / "staging"
    bu.stage_files([repd_entry], staging)

    monkeypatch.setattr(
        bu,
        "run_cli",
        Mock(
            side_effect=RuntimeError(
                "Permission denied"
            )
        ),
    )

    with pytest.raises(
        RuntimeError,
        match="Permission denied",
    ):
        bu.upload_source_directory(
            staging,
            "repd",
            DEFAULT_VOLUME,
            DEFAULT_PROFILE,
            8,
        )


# ============================================================
# Bulk transfer controller tests
# ============================================================


def test_bulk_dry_run(
    monkeypatch,
    tmp_path,
    upload_entries,
):
    mock_cli = Mock()
    mock_stage = Mock()

    monkeypatch.setattr(bu, "run_cli", mock_cli)
    monkeypatch.setattr(bu, "stage_files", mock_stage)

    manifest = tmp_path / "manifest.json"

    results = bu.bulk_upload(
        upload_entries,
        manifest_path=manifest,
        dry_run=True,
    )

    assert len(results) == len(upload_entries)
    assert set(results.values()) == {"planned"}

    mock_cli.assert_not_called()
    mock_stage.assert_not_called()

    assert not manifest.exists()


def test_bulk_rejects_empty_inventory():
    with pytest.raises(
        ValueError,
        match="Upload inventory is empty",
    ):
        bu.bulk_upload([], dry_run=True)


def test_bulk_rejects_duplicate_destinations(repd_entry):
    with pytest.raises(
        ValueError,
        match="Duplicate destination paths",
    ):
        bu.bulk_upload(
            [repd_entry, repd_entry],
            dry_run=True,
        )


def test_bulk_rejects_invalid_volume(repd_entry):
    with pytest.raises(
        ValueError,
        match="Unity Catalog",
    ):
        bu.bulk_upload(
            [repd_entry],
            volume="/tmp/data",
            dry_run=True,
        )


def test_bulk_rejects_invalid_concurrency(repd_entry):
    with pytest.raises(
        ValueError,
        match="Concurrency",
    ):
        bu.bulk_upload(
            [repd_entry],
            concurrency=0,
            dry_run=True,
        )


def test_bulk_success(
    monkeypatch,
    tmp_path,
    upload_entries,
):
    monkeypatch.setattr(
        bu,
        "run_cli",
        Mock(return_value=""),
    )

    results = bu.bulk_upload(
        upload_entries,
        manifest_path=tmp_path / "manifest.json",
    )

    assert len(results) == len(upload_entries)

    assert set(results.values()) == {
        "uploaded_unverified"
    }


def test_bulk_uploads_each_source_once(
    monkeypatch,
    tmp_path,
    upload_entries,
):
    mock_upload = Mock()

    monkeypatch.setattr(
        bu,
        "upload_source_directory",
        mock_upload,
    )

    monkeypatch.setattr(
        bu,
        "run_cli",
        Mock(return_value=""),
    )

    bu.bulk_upload(
        upload_entries,
        manifest_path=tmp_path / "manifest.json",
    )

    assert mock_upload.call_count == len(bu.SOURCES)

    uploaded_sources = {
        call.kwargs["source"]
        for call in mock_upload.call_args_list
    }

    assert uploaded_sources == set(bu.SOURCES)


def test_bulk_propagates_configuration(
    monkeypatch,
    tmp_path,
    repd_entry,
):
    mock_upload = Mock()

    monkeypatch.setattr(
        bu,
        "upload_source_directory",
        mock_upload,
    )

    monkeypatch.setattr(
        bu,
        "run_cli",
        Mock(return_value=""),
    )

    custom_volume = "/Volumes/test/raw/files"

    bu.bulk_upload(
        [repd_entry],
        volume=custom_volume,
        profile="custom",
        concurrency=4,
        manifest_path=tmp_path / "manifest.json",
    )

    arguments = mock_upload.call_args.kwargs

    assert arguments["volume"] == custom_volume
    assert arguments["profile"] == "custom"
    assert arguments["concurrency"] == 4


def test_bulk_writes_expected_manifest(
    monkeypatch,
    tmp_path,
    upload_entries,
):
    monkeypatch.setattr(
        bu,
        "run_cli",
        Mock(return_value=""),
    )

    manifest_path = tmp_path / "manifest.json"

    bu.bulk_upload(
        upload_entries,
        manifest_path=manifest_path,
    )

    manifest = json.loads(
        manifest_path.read_text(encoding="utf-8")
    )

    assert manifest["file_count"] == len(upload_entries)

    assert manifest["total_bytes"] == sum(
        entry.size_bytes
        for entry in upload_entries
    )

    assert manifest["destination_volume"] == DEFAULT_VOLUME

    assert {
        record["status"]
        for record in manifest["files"]
    } == {"uploaded_unverified"}


def test_bulk_manifest_contains_expected_checksums(
    monkeypatch,
    tmp_path,
    upload_entries,
):
    monkeypatch.setattr(
        bu,
        "run_cli",
        Mock(return_value=""),
    )

    manifest_path = tmp_path / "manifest.json"

    bu.bulk_upload(
        upload_entries,
        manifest_path=manifest_path,
    )

    manifest = json.loads(
        manifest_path.read_text(encoding="utf-8")
    )

    expected = {
        entry.relative_path: entry.sha256
        for entry in upload_entries
    }

    actual = {
        record["relative_path"]: record["sha256"]
        for record in manifest["files"]
    }

    assert actual == expected


def test_bulk_uploads_manifest_to_volume(
    monkeypatch,
    tmp_path,
    repd_entry,
):
    mock_cli = Mock(return_value="")

    monkeypatch.setattr(bu, "run_cli", mock_cli)

    manifest_path = tmp_path / "manifest.json"

    bu.bulk_upload(
        [repd_entry],
        manifest_path=manifest_path,
    )

    final_command = mock_cli.call_args_list[-1].args[0]

    assert final_command == [
        "fs",
        "cp",
        str(manifest_path),
        (
            "dbfs:/Volumes/greengrid/raw/source_files/"
            "_manifests/manifest.json"
        ),
    ]


def test_bulk_partial_transfer_failure(
    monkeypatch,
    tmp_path,
    upload_entries,
):
    def fake_upload(**kwargs):
        if kwargs["source"] == "weather":
            raise RuntimeError("Partial transfer")

    monkeypatch.setattr(
        bu,
        "upload_source_directory",
        fake_upload,
    )

    monkeypatch.setattr(
        bu,
        "run_cli",
        Mock(return_value=""),
    )

    results = bu.bulk_upload(
        upload_entries,
        manifest_path=tmp_path / "manifest.json",
    )

    for entry in upload_entries:
        expected = (
            "transfer_uncertain"
            if entry.source == "weather"
            else "uploaded_unverified"
        )

        assert results[entry.relative_path] == expected


def test_bulk_timeout_marks_transfer_uncertain(
    monkeypatch,
    tmp_path,
    repd_entry,
):
    monkeypatch.setattr(
        bu,
        "upload_source_directory",
        Mock(
            side_effect=subprocess.TimeoutExpired(
                cmd="databricks",
                timeout=300,
            )
        ),
    )

    monkeypatch.setattr(
        bu,
        "run_cli",
        Mock(return_value=""),
    )

    results = bu.bulk_upload(
        [repd_entry],
        manifest_path=tmp_path / "manifest.json",
    )

    assert results[repd_entry.relative_path] == (
        "transfer_uncertain"
    )


def test_bulk_failure_recorded_in_manifest(
    monkeypatch,
    tmp_path,
    repd_entry,
):
    monkeypatch.setattr(
        bu,
        "upload_source_directory",
        Mock(
            side_effect=RuntimeError("Upload failed")
        ),
    )

    monkeypatch.setattr(
        bu,
        "run_cli",
        Mock(return_value=""),
    )

    manifest_path = tmp_path / "manifest.json"

    bu.bulk_upload(
        [repd_entry],
        manifest_path=manifest_path,
    )

    manifest = json.loads(
        manifest_path.read_text(encoding="utf-8")
    )

    assert manifest["files"][0]["status"] == (
        "transfer_uncertain"
    )


def test_bulk_staging_failure_prevents_remote_writes(
    monkeypatch,
    tmp_path,
    repd_entry,
):
    mock_cli = Mock()

    monkeypatch.setattr(bu, "run_cli", mock_cli)

    monkeypatch.setattr(
        bu,
        "stage_files",
        Mock(
            side_effect=ValueError("Staging failed")
        ),
    )

    with pytest.raises(
        ValueError,
        match="Staging failed",
    ):
        bu.bulk_upload(
            [repd_entry],
            manifest_path=tmp_path / "manifest.json",
        )

    mock_cli.assert_not_called()


def test_bulk_staging_failure_preserves_pending_manifest(
    monkeypatch,
    tmp_path,
    repd_entry,
):
    monkeypatch.setattr(
        bu,
        "stage_files",
        Mock(
            side_effect=ValueError("Staging failed")
        ),
    )

    manifest_path = tmp_path / "manifest.json"

    with pytest.raises(ValueError):
        bu.bulk_upload(
            [repd_entry],
            manifest_path=manifest_path,
        )

    manifest = json.loads(
        manifest_path.read_text(encoding="utf-8")
    )

    assert manifest["files"][0]["status"] == "pending"


def test_bulk_cleans_temporary_staging_directory(
    monkeypatch,
    tmp_path,
    upload_entries,
):
    staging_paths = []

    def fake_upload(**kwargs):
        staging = kwargs["staging_directory"]

        assert staging.exists()

        staging_paths.append(staging)

    monkeypatch.setattr(
        bu,
        "upload_source_directory",
        fake_upload,
    )

    monkeypatch.setattr(
        bu,
        "run_cli",
        Mock(return_value=""),
    )

    bu.bulk_upload(
        upload_entries,
        manifest_path=tmp_path / "manifest.json",
    )

    assert staging_paths

    for path in staging_paths:
        assert not path.exists()


def test_bulk_manifest_upload_failure_propagates(
    monkeypatch,
    tmp_path,
    repd_entry,
):
    monkeypatch.setattr(
        bu,
        "upload_source_directory",
        Mock(),
    )

    def fake_cli(arguments, profile):
        if arguments[:2] == ["fs", "cp"]:
            raise RuntimeError("Manifest upload failed")

        return ""

    monkeypatch.setattr(bu, "run_cli", fake_cli)

    manifest_path = tmp_path / "manifest.json"

    with pytest.raises(
        RuntimeError,
        match="Manifest upload failed",
    ):
        bu.bulk_upload(
            [repd_entry],
            manifest_path=manifest_path,
        )

    assert manifest_path.exists()


def test_bulk_never_marks_files_as_verified(
    monkeypatch,
    tmp_path,
    upload_entries,
):
    monkeypatch.setattr(
        bu,
        "run_cli",
        Mock(return_value=""),
    )

    results = bu.bulk_upload(
        upload_entries,
        manifest_path=tmp_path / "manifest.json",
    )

    assert "uploaded_verified" not in results.values()
    assert "existing_verified" not in results.values()
