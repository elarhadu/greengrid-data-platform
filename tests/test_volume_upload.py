
"""Tests for GreenGrid Unity Catalog volume uploads."""

import hashlib
import json
import subprocess

from pathlib import Path
from unittest.mock import Mock

import pytest

from greengrid.storage import volume_upload as vu


# ============================================================
# Fixtures and helpers
# ============================================================


def create_raw_file(
    root: Path,
    source: str,
    filename: str,
    content: bytes = b'{"test": true}',
) -> Path:
    """Create a raw file and matching ingestion metadata."""

    directory = root / "data" / "raw" / source
    directory.mkdir(parents=True, exist_ok=True)

    path = directory / filename
    path.write_bytes(content)

    metadata = {
        "filename": filename,
        "sha256": hashlib.sha256(content).hexdigest(),
        "file_size_bytes": len(content),
    }

    path.with_suffix(".metadata.json").write_text(
        json.dumps(metadata),
        encoding="utf-8",
    )

    return path


@pytest.fixture
def project_root(tmp_path):
    """Create a representative GreenGrid data directory."""

    create_raw_file(
        tmp_path,
        "repd",
        "repd_october_2026.csv",
        b"Ref ID,Site Name\n1,Test Site\n",
    )

    create_raw_file(
        tmp_path,
        "elexon",
        "agws_20250101T000000Z_20250107T000000Z.json",
    )

    create_raw_file(
        tmp_path,
        "weather",
        "weather_SOL-001_20250101_20250131_2e1d44514c243f4b.json",
    )

    create_raw_file(
        tmp_path,
        "prices",
        "mid_20250101_20250131.json",
    )

    reference_directory = (
        tmp_path / "data" / "processed" / "weather"
    )

    reference_directory.mkdir(parents=True)

    for filename in vu.WEATHER_REFERENCE_FILES:
        (reference_directory / filename).write_text(
            "id,value\n1,test\n",
            encoding="utf-8",
        )

    return tmp_path


@pytest.fixture
def upload_entry(tmp_path):
    """Create an individual upload manifest entry."""

    path = tmp_path / "example.json"
    path.write_bytes(b'{"value": 100}')

    return vu.build_upload_file(path, "prices")


# ============================================================
# SHA-256 checksum tests
# ============================================================


def test_calculate_sha256_known_content(tmp_path):
    path = tmp_path / "test.txt"
    path.write_bytes(b"GreenGrid")

    expected = hashlib.sha256(b"GreenGrid").hexdigest()

    assert vu.calculate_sha256(path) == expected


def test_calculate_sha256_empty_file(tmp_path):
    path = tmp_path / "empty.txt"
    path.touch()

    assert vu.calculate_sha256(path) == (
        hashlib.sha256(b"").hexdigest()
    )


def test_calculate_sha256_large_file(tmp_path):
    content = b"x" * (3 * 1024 * 1024)
    path = tmp_path / "large.txt"
    path.write_bytes(content)

    assert vu.calculate_sha256(path) == (
        hashlib.sha256(content).hexdigest()
    )


def test_calculate_sha256_missing_file(tmp_path):
    with pytest.raises(FileNotFoundError):
        vu.calculate_sha256(tmp_path / "missing.txt")


def test_checksum_changes_when_content_changes(tmp_path):
    path = tmp_path / "test.txt"
    path.write_bytes(b"original")

    original = vu.calculate_sha256(path)

    path.write_bytes(b"modified")

    assert vu.calculate_sha256(path) != original


# ============================================================
# Upload entry tests
# ============================================================


def test_build_upload_file_source(upload_entry):
    assert upload_entry.source == "prices"


def test_build_upload_file_relative_path(upload_entry):
    assert upload_entry.relative_path == "prices/example.json"


def test_build_upload_file_size(upload_entry):
    assert upload_entry.size_bytes == len(b'{"value": 100}')


def test_build_upload_file_checksum(upload_entry):
    assert upload_entry.sha256 == hashlib.sha256(
        b'{"value": 100}'
    ).hexdigest()


# ============================================================
# Metadata validation tests
# ============================================================


def test_validate_metadata_valid(tmp_path):
    path = create_raw_file(
        tmp_path,
        "prices",
        "mid_20250101_20250131.json",
    )

    vu.validate_metadata(
        path,
        path.with_suffix(".metadata.json"),
    )


def test_validate_metadata_missing(tmp_path):
    path = tmp_path / "data.json"
    path.write_bytes(b"test")

    with pytest.raises(
        FileNotFoundError,
        match="Missing metadata",
    ):
        vu.validate_metadata(
            path,
            path.with_suffix(".metadata.json"),
        )


def test_validate_metadata_checksum_mismatch(tmp_path):
    path = create_raw_file(
        tmp_path,
        "prices",
        "mid_20250101_20250131.json",
    )

    path.write_bytes(b"modified")

    with pytest.raises(ValueError, match="Checksum mismatch"):
        vu.validate_metadata(
            path,
            path.with_suffix(".metadata.json"),
        )


def test_validate_metadata_missing_checksum(tmp_path):
    path = tmp_path / "data.json"
    path.write_bytes(b"test")

    metadata = path.with_suffix(".metadata.json")
    metadata.write_text("{}", encoding="utf-8")

    with pytest.raises(
        ValueError,
        match="Missing SHA-256 checksum",
    ):
        vu.validate_metadata(path, metadata)


def test_validate_metadata_invalid_checksum_type(tmp_path):
    path = tmp_path / "data.json"
    path.write_bytes(b"test")

    metadata = path.with_suffix(".metadata.json")

    metadata.write_text(
        json.dumps({"sha256": 123}),
        encoding="utf-8",
    )

    with pytest.raises(
        ValueError,
        match="Missing SHA-256 checksum",
    ):
        vu.validate_metadata(path, metadata)


def test_validate_metadata_size_mismatch(tmp_path):
    path = create_raw_file(
        tmp_path,
        "prices",
        "mid_20250101_20250131.json",
    )

    metadata_path = path.with_suffix(".metadata.json")

    metadata = json.loads(
        metadata_path.read_text(encoding="utf-8")
    )

    metadata["file_size_bytes"] = 999999

    metadata_path.write_text(
        json.dumps(metadata),
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="File size mismatch"):
        vu.validate_metadata(path, metadata_path)


def test_validate_metadata_without_optional_size(tmp_path):
    path = tmp_path / "data.json"
    path.write_bytes(b"test")

    metadata = path.with_suffix(".metadata.json")

    metadata.write_text(
        json.dumps({
            "sha256": vu.calculate_sha256(path),
        }),
        encoding="utf-8",
    )

    vu.validate_metadata(path, metadata)


def test_validate_metadata_invalid_json(tmp_path):
    path = tmp_path / "data.json"
    path.write_bytes(b"test")

    metadata = path.with_suffix(".metadata.json")
    metadata.write_text("invalid json", encoding="utf-8")

    with pytest.raises(json.JSONDecodeError):
        vu.validate_metadata(path, metadata)


# ============================================================
# Production file discovery tests
# ============================================================


def test_discover_expected_file_count(project_root):
    entries = vu.discover_upload_files(project_root)

    assert len(entries) == 11


def test_discover_all_sources(project_root):
    entries = vu.discover_upload_files(project_root)

    assert {entry.source for entry in entries} == {
        "repd",
        "elexon",
        "weather",
        "prices",
        "weather_reference",
    }


def test_discover_metadata_files(project_root):
    entries = vu.discover_upload_files(project_root)

    metadata = [
        entry for entry in entries
        if entry.relative_path.endswith(".metadata.json")
    ]

    assert len(metadata) == 4


def test_discover_weather_reference_files(project_root):
    entries = vu.discover_upload_files(project_root)

    references = {
        entry.local_path.name
        for entry in entries
        if entry.source == "weather_reference"
    }

    assert references == set(vu.WEATHER_REFERENCE_FILES)


@pytest.mark.parametrize(
    "source,filename",
    [
        ("elexon", "agws_sample_20261001.json"),
        ("weather", "weather_sample_SOL-011_20250101.json"),
        ("prices", "mid_probe_ninety_days.json"),
        ("prices", "mid_sample_20250101.json"),
        ("repd", ".DS_Store"),
        ("weather", "unexpected.json"),
        ("prices", "notes.txt"),
    ],
)
def test_discover_excludes_nonproduction_files(
    project_root,
    source,
    filename,
):
    path = project_root / "data" / "raw" / source / filename
    path.write_bytes(b"excluded")

    entries = vu.discover_upload_files(project_root)

    assert len(entries) == 11

    assert filename not in {
        entry.local_path.name for entry in entries
    }


def test_discover_missing_source_directory(project_root):
    directory = project_root / "data" / "raw" / "prices"

    for path in directory.iterdir():
        path.unlink()

    directory.rmdir()

    with pytest.raises(FileNotFoundError):
        vu.discover_upload_files(project_root)


def test_discover_empty_source_directory(project_root):
    directory = project_root / "data" / "raw" / "prices"

    for path in directory.iterdir():
        path.unlink()

    with pytest.raises(ValueError, match="No production files"):
        vu.discover_upload_files(project_root)


def test_discover_missing_metadata(project_root):
    directory = project_root / "data" / "raw" / "prices"

    for path in directory.glob("*.metadata.json"):
        path.unlink()

    with pytest.raises(FileNotFoundError):
        vu.discover_upload_files(project_root)


def test_discover_orphaned_metadata(project_root):
    path = (
        project_root
        / "data"
        / "raw"
        / "prices"
        / "orphan.metadata.json"
    )

    path.write_text("{}", encoding="utf-8")

    with pytest.raises(ValueError, match="Unexpected metadata"):
        vu.discover_upload_files(project_root)


def test_discover_missing_reference_file(project_root):
    path = (
        project_root
        / "data"
        / "processed"
        / "weather"
        / "weather_locations.csv"
    )

    path.unlink()

    with pytest.raises(FileNotFoundError):
        vu.discover_upload_files(project_root)


def test_discover_unique_destination_paths(project_root):
    entries = vu.discover_upload_files(project_root)

    paths = [entry.relative_path for entry in entries]

    assert len(paths) == len(set(paths))


def test_discover_checksums_match_local_files(project_root):
    entries = vu.discover_upload_files(project_root)

    for entry in entries:
        assert entry.sha256 == vu.calculate_sha256(
            entry.local_path
        )


# ============================================================
# Remote path tests
# ============================================================


def test_remote_path_default_volume():
    assert vu.remote_path(vu.DEFAULT_VOLUME) == (
        "dbfs:/Volumes/greengrid/raw/source_files/"
    )


def test_remote_path_with_filename():
    assert vu.remote_path(
        vu.DEFAULT_VOLUME,
        "prices/example.json",
    ) == (
        "dbfs:/Volumes/greengrid/raw/source_files/"
        "prices/example.json"
    )


def test_remote_path_handles_slashes():
    assert vu.remote_path(
        vu.DEFAULT_VOLUME + "/",
        "/prices/example.json",
    ) == (
        "dbfs:/Volumes/greengrid/raw/source_files/"
        "prices/example.json"
    )


@pytest.mark.parametrize(
    "volume",
    [
        "/tmp/data",
        "dbfs:/data",
        "relative/path",
        "",
    ],
)
def test_remote_path_rejects_invalid_volume(volume):
    with pytest.raises(ValueError, match="Unity Catalog"):
        vu.remote_path(volume)


# ============================================================
# Databricks CLI tests
# ============================================================


def test_run_cli_success(monkeypatch):
    mock_run = Mock(
        return_value=subprocess.CompletedProcess(
            args=[],
            returncode=0,
            stdout="success",
            stderr="",
        )
    )

    monkeypatch.setattr(vu.subprocess, "run", mock_run)

    result = vu.run_cli(["fs", "ls", "dbfs:/test"])

    assert result == "success"

    mock_run.assert_called_once_with(
        [
            "databricks",
            "fs",
            "ls",
            "dbfs:/test",
            "--profile",
            "greengrid",
        ],
        capture_output=True,
        text=True,
        check=False,
        timeout=300,
    )


def test_run_cli_custom_profile(monkeypatch):
    mock_run = Mock(
        return_value=subprocess.CompletedProcess(
            args=[],
            returncode=0,
            stdout="",
            stderr="",
        )
    )

    monkeypatch.setattr(vu.subprocess, "run", mock_run)

    vu.run_cli(["fs", "ls", "dbfs:/test"], "custom")

    command = mock_run.call_args.args[0]

    assert command[-2:] == ["--profile", "custom"]


def test_run_cli_failure(monkeypatch):
    monkeypatch.setattr(
        vu.subprocess,
        "run",
        Mock(
            return_value=subprocess.CompletedProcess(
                args=[],
                returncode=1,
                stdout="",
                stderr="Permission denied",
            )
        ),
    )

    with pytest.raises(RuntimeError, match="Permission denied"):
        vu.run_cli(["fs", "ls", "dbfs:/test"])


def test_run_cli_failure_uses_stdout(monkeypatch):
    monkeypatch.setattr(
        vu.subprocess,
        "run",
        Mock(
            return_value=subprocess.CompletedProcess(
                args=[],
                returncode=1,
                stdout="Command failed",
                stderr="",
            )
        ),
    )

    with pytest.raises(RuntimeError, match="Command failed"):
        vu.run_cli(["fs", "ls", "dbfs:/test"])


def test_run_cli_timeout(monkeypatch):
    monkeypatch.setattr(
        vu.subprocess,
        "run",
        Mock(
            side_effect=subprocess.TimeoutExpired(
                cmd="databricks",
                timeout=300,
            )
        ),
    )

    with pytest.raises(subprocess.TimeoutExpired):
        vu.run_cli(["fs", "ls", "dbfs:/test"])


# ============================================================
# Remote integrity verification tests
# ============================================================


def test_verify_file_success(monkeypatch, upload_entry):
    def fake_cli(arguments, profile):
        destination = Path(arguments[-1])

        destination.write_bytes(
            upload_entry.local_path.read_bytes()
        )

        return ""

    monkeypatch.setattr(vu, "run_cli", fake_cli)

    vu.verify_file(
        upload_entry,
        vu.DEFAULT_VOLUME,
        vu.DEFAULT_PROFILE,
    )


def test_verify_file_size_mismatch(monkeypatch, upload_entry):
    def fake_cli(arguments, profile):
        Path(arguments[-1]).write_bytes(b"wrong")
        return ""

    monkeypatch.setattr(vu, "run_cli", fake_cli)

    with pytest.raises(ValueError, match="Remote size mismatch"):
        vu.verify_file(
            upload_entry,
            vu.DEFAULT_VOLUME,
            vu.DEFAULT_PROFILE,
        )


def test_verify_file_checksum_mismatch(
    monkeypatch,
    upload_entry,
):
    def fake_cli(arguments, profile):
        content = b"x" * upload_entry.size_bytes
        Path(arguments[-1]).write_bytes(content)
        return ""

    monkeypatch.setattr(vu, "run_cli", fake_cli)

    with pytest.raises(
        ValueError,
        match="Remote checksum mismatch",
    ):
        vu.verify_file(
            upload_entry,
            vu.DEFAULT_VOLUME,
            vu.DEFAULT_PROFILE,
        )


def test_verify_file_download_failure(
    monkeypatch,
    upload_entry,
):
    monkeypatch.setattr(
        vu,
        "run_cli",
        Mock(side_effect=RuntimeError("Download failed")),
    )

    with pytest.raises(RuntimeError, match="Download failed"):
        vu.verify_file(
            upload_entry,
            vu.DEFAULT_VOLUME,
            vu.DEFAULT_PROFILE,
        )


# ============================================================
# Upload manifest tests
# ============================================================


def test_write_manifest_creates_file(tmp_path, upload_entry):
    destination = tmp_path / "state" / "manifest.json"

    vu.write_manifest(
        [upload_entry],
        destination,
        vu.DEFAULT_VOLUME,
        {},
    )

    assert destination.is_file()


def test_write_manifest_contains_expected_fields(
    tmp_path,
    upload_entry,
):
    destination = tmp_path / "manifest.json"

    vu.write_manifest(
        [upload_entry],
        destination,
        vu.DEFAULT_VOLUME,
        {upload_entry.relative_path: "uploaded_verified"},
    )

    manifest = json.loads(
        destination.read_text(encoding="utf-8")
    )

    assert manifest["file_count"] == 1
    assert manifest["total_bytes"] == upload_entry.size_bytes
    assert manifest["destination_volume"] == vu.DEFAULT_VOLUME
    assert "created_at_utc" in manifest

    record = manifest["files"][0]

    assert record["sha256"] == upload_entry.sha256
    assert record["relative_path"] == upload_entry.relative_path
    assert record["status"] == "uploaded_verified"


def test_write_manifest_defaults_to_pending(
    tmp_path,
    upload_entry,
):
    destination = tmp_path / "manifest.json"

    vu.write_manifest(
        [upload_entry],
        destination,
        vu.DEFAULT_VOLUME,
        {},
    )

    manifest = json.loads(
        destination.read_text(encoding="utf-8")
    )

    assert manifest["files"][0]["status"] == "pending"


def test_write_manifest_excludes_absolute_local_path(
    tmp_path,
    upload_entry,
):
    destination = tmp_path / "manifest.json"

    vu.write_manifest(
        [upload_entry],
        destination,
        vu.DEFAULT_VOLUME,
        {},
    )

    manifest = json.loads(
        destination.read_text(encoding="utf-8")
    )

    assert "local_path" not in manifest["files"][0]


def test_write_manifest_removes_temporary_file(
    tmp_path,
    upload_entry,
):
    destination = tmp_path / "manifest.json"

    vu.write_manifest(
        [upload_entry],
        destination,
        vu.DEFAULT_VOLUME,
        {},
    )

    assert not destination.with_suffix(".tmp").exists()


def test_write_manifest_updates_existing_status(
    tmp_path,
    upload_entry,
):
    destination = tmp_path / "manifest.json"

    vu.write_manifest(
        [upload_entry],
        destination,
        vu.DEFAULT_VOLUME,
        {},
    )

    vu.write_manifest(
        [upload_entry],
        destination,
        vu.DEFAULT_VOLUME,
        {upload_entry.relative_path: "existing_verified"},
    )

    manifest = json.loads(
        destination.read_text(encoding="utf-8")
    )

    assert manifest["files"][0]["status"] == "existing_verified"


# ============================================================
# Upload execution tests
# ============================================================


def test_upload_dry_run_no_remote_calls(
    monkeypatch,
    tmp_path,
    upload_entry,
):
    mock_cli = Mock()
    monkeypatch.setattr(vu, "run_cli", mock_cli)

    destination = tmp_path / "manifest.json"

    results = vu.upload_files(
        [upload_entry],
        manifest_path=destination,
        dry_run=True,
    )

    assert results == {
        upload_entry.relative_path: "planned"
    }

    mock_cli.assert_not_called()

    assert not destination.exists()


def test_upload_success(monkeypatch, tmp_path, upload_entry):
    mock_cli = Mock(return_value="")
    mock_verify = Mock()

    monkeypatch.setattr(vu, "run_cli", mock_cli)
    monkeypatch.setattr(vu, "verify_file", mock_verify)

    destination = tmp_path / "manifest.json"

    results = vu.upload_files(
        [upload_entry],
        manifest_path=destination,
    )

    assert results[upload_entry.relative_path] == (
        "uploaded_verified"
    )

    mock_verify.assert_called_once()

    assert destination.exists()


def test_upload_does_not_use_overwrite(
    monkeypatch,
    tmp_path,
    upload_entry,
):
    mock_cli = Mock(return_value="")

    monkeypatch.setattr(vu, "run_cli", mock_cli)
    monkeypatch.setattr(vu, "verify_file", Mock())

    vu.upload_files(
        [upload_entry],
        manifest_path=tmp_path / "manifest.json",
    )

    for call in mock_cli.call_args_list:
        assert "--overwrite" not in call.args[0]


def test_upload_existing_file_verified(
    monkeypatch,
    tmp_path,
    upload_entry,
):
    def fake_cli(arguments, profile):
        if arguments[:2] == ["fs", "cp"]:
            raise RuntimeError("File already exists")

        return ""

    monkeypatch.setattr(vu, "run_cli", fake_cli)
    monkeypatch.setattr(vu, "verify_file", Mock())

    results = vu.upload_files(
        [upload_entry],
        manifest_path=tmp_path / "manifest.json",
    )

    assert results[upload_entry.relative_path] == (
        "existing_verified"
    )


def test_upload_existing_file_checksum_mismatch(
    monkeypatch,
    tmp_path,
    upload_entry,
):
    def fake_cli(arguments, profile):
        if arguments[:2] == ["fs", "cp"]:
            raise RuntimeError("File already exists")

        return ""

    monkeypatch.setattr(vu, "run_cli", fake_cli)

    monkeypatch.setattr(
        vu,
        "verify_file",
        Mock(side_effect=ValueError("Checksum mismatch")),
    )

    results = vu.upload_files(
        [upload_entry],
        manifest_path=tmp_path / "manifest.json",
    )

    assert results[upload_entry.relative_path] == "failed"


def test_upload_verification_failure(
    monkeypatch,
    tmp_path,
    upload_entry,
):
    monkeypatch.setattr(vu, "run_cli", Mock(return_value=""))

    monkeypatch.setattr(
        vu,
        "verify_file",
        Mock(side_effect=RuntimeError("Verification failed")),
    )

    results = vu.upload_files(
        [upload_entry],
        manifest_path=tmp_path / "manifest.json",
    )

    assert results[upload_entry.relative_path] == "failed"


def test_upload_detects_local_file_changes(
    monkeypatch,
    tmp_path,
    upload_entry,
):
    upload_entry.local_path.write_bytes(b"modified")

    mock_cli = Mock(return_value="")
    mock_verify = Mock()

    monkeypatch.setattr(vu, "run_cli", mock_cli)
    monkeypatch.setattr(vu, "verify_file", mock_verify)

    results = vu.upload_files(
        [upload_entry],
        manifest_path=tmp_path / "manifest.json",
    )

    assert results[upload_entry.relative_path] == "failed"

    mock_verify.assert_not_called()

    for call in mock_cli.call_args_list:
        assert call.args[0][:2] != ["fs", "cp"]


def test_upload_failure_does_not_stop_remaining_files(
    monkeypatch,
    tmp_path,
    upload_entry,
):
    second_path = tmp_path / "second.json"
    second_path.write_bytes(b"second")

    second_entry = vu.build_upload_file(
        second_path,
        "prices",
    )

    monkeypatch.setattr(vu, "run_cli", Mock(return_value=""))

    monkeypatch.setattr(
        vu,
        "verify_file",
        Mock(
            side_effect=[
                RuntimeError("First verification failed"),
                None,
            ]
        ),
    )

    results = vu.upload_files(
        [upload_entry, second_entry],
        manifest_path=tmp_path / "manifest.json",
    )

    assert results[upload_entry.relative_path] == "failed"

    assert results[second_entry.relative_path] == (
        "uploaded_verified"
    )


def test_upload_records_failure_in_manifest(
    monkeypatch,
    tmp_path,
    upload_entry,
):
    monkeypatch.setattr(vu, "run_cli", Mock(return_value=""))

    monkeypatch.setattr(
        vu,
        "verify_file",
        Mock(side_effect=RuntimeError("Failed")),
    )

    destination = tmp_path / "manifest.json"

    vu.upload_files(
        [upload_entry],
        manifest_path=destination,
    )

    manifest = json.loads(
        destination.read_text(encoding="utf-8")
    )

    assert manifest["files"][0]["status"] == "failed"


def test_upload_directory_creation_failure(
    monkeypatch,
    tmp_path,
    upload_entry,
):
    monkeypatch.setattr(
        vu,
        "run_cli",
        Mock(side_effect=RuntimeError("Permission denied")),
    )

    with pytest.raises(RuntimeError, match="Permission denied"):
        vu.upload_files(
            [upload_entry],
            manifest_path=tmp_path / "manifest.json",
        )


def test_upload_empty_inventory(monkeypatch, tmp_path):
    mock_cli = Mock()

    monkeypatch.setattr(vu, "run_cli", mock_cli)

    results = vu.upload_files(
        [],
        manifest_path=tmp_path / "manifest.json",
    )

    assert results == {}

    mock_cli.assert_not_called()
