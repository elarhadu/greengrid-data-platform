import hashlib
import json
from unittest.mock import Mock, MagicMock
import requests

import pandas as pd
import pytest

from greengrid.ingestion import repd


REQUIRED_COLUMNS = [
    "Ref ID",
    "Site Name",
    "Technology Type"
]


@pytest.fixture
def sample_dataframe():
    """Provide a small synthetic dataset for testing."""

    return pd.DataFrame({
        "Ref ID": [1, 2],
        "Site Name": [
            "Test Solar Farm",
            "Test Wind Farm"
        ],
        "Technology Type": [
            "Solar Photovoltaics",
            "Wind Onshore"
        ]
    })


@pytest.fixture
def source_config(tmp_path, monkeypatch):
    """Provide isolated configuration for ingestion tests."""

    config = {
        "name": "Test REPD",
        "provider": "DESNZ",
        "publication": "Test publication",
        "url": "https://example.com/repd.csv",
        "encoding": "cp1252",
        "raw_directory": "raw/repd",
        "filename": "test_repd.csv",
        "timeout": 60,
        "licence": "Open Government Licence v3.0",
        "required_columns": REQUIRED_COLUMNS
    }

    monkeypatch.setattr(repd, "ROOT_DIR", tmp_path)

    monkeypatch.setattr(
        repd,
        "load_config",
        lambda: {"sources": {"repd": config}}
    )

    raw_directory = tmp_path / config["raw_directory"]
    raw_directory.mkdir(parents=True)

    return config, raw_directory


def test_valid_schema(sample_dataframe):
    """A valid dataset should pass schema validation."""

    repd.validate_schema(
        sample_dataframe,
        REQUIRED_COLUMNS
    )


def test_missing_required_column(sample_dataframe):
    """Missing required columns should raise an error."""

    invalid_df = sample_dataframe.drop(
        columns=["Ref ID"]
    )

    with pytest.raises(
        ValueError,
        match="Missing required columns"
    ):
        repd.validate_schema(
            invalid_df,
            REQUIRED_COLUMNS
        )


def test_empty_dataset():
    """An empty dataset should be rejected."""

    empty_df = pd.DataFrame(
        columns=REQUIRED_COLUMNS
    )

    with pytest.raises(
        ValueError,
        match="contains no records"
    ):
        repd.validate_schema(
            empty_df,
            REQUIRED_COLUMNS
        )


def test_additional_columns(sample_dataframe):
    """Additional source columns should be accepted."""

    sample_dataframe["Extra Column"] = "Test"

    repd.validate_schema(
        sample_dataframe,
        REQUIRED_COLUMNS
    )


def test_existing_file_ingestion(
    sample_dataframe,
    source_config,
    monkeypatch
):
    """An existing source file should not be downloaded."""

    config, raw_directory = source_config

    file_path = raw_directory / config["filename"]

    sample_dataframe.to_csv(
        file_path,
        index=False,
        encoding=config["encoding"]
    )

    mock_session = Mock()

    monkeypatch.setattr(
        repd,
        "create_session",
        mock_session
    )

    result = repd.ingest_repd()

    assert result == file_path

    mock_session.assert_not_called()


def test_metadata_generation(
    sample_dataframe,
    source_config
):
    """Ingestion should generate accurate metadata."""

    config, raw_directory = source_config

    file_path = raw_directory / config["filename"]

    sample_dataframe.to_csv(
        file_path,
        index=False,
        encoding=config["encoding"]
    )

    repd.ingest_repd()

    metadata_path = file_path.with_suffix(
        ".metadata.json"
    )

    assert metadata_path.exists()

    metadata = json.loads(
        metadata_path.read_text(encoding="utf-8")
    )

    assert metadata["row_count"] == 2
    assert metadata["column_count"] == 3
    assert metadata["schema_validation"] == "passed"
    assert metadata["downloaded_this_run"] is False


def test_file_checksum(
    sample_dataframe,
    source_config
):
    """Metadata should contain the correct file checksum."""

    config, raw_directory = source_config

    file_path = raw_directory / config["filename"]

    sample_dataframe.to_csv(
        file_path,
        index=False,
        encoding=config["encoding"]
    )

    expected_checksum = hashlib.sha256(
        file_path.read_bytes()
    ).hexdigest()

    repd.ingest_repd()

    metadata = json.loads(
        file_path.with_suffix(
            ".metadata.json"
        ).read_text(encoding="utf-8")
    )

    assert metadata["sha256"] == expected_checksum


def test_invalid_source_file(source_config):
    """An invalid source file should fail ingestion."""

    config, raw_directory = source_config

    file_path = raw_directory / config["filename"]

    file_path.write_text(
        "invalid_column\ninvalid_value\n",
        encoding=config["encoding"]
    )

    with pytest.raises(
        ValueError,
        match="Missing required columns"
    ):
        repd.ingest_repd()

    assert not file_path.with_suffix(
        ".metadata.json"
    ).exists()

@pytest.fixture
def mock_http(monkeypatch):
    """Simulate HTTP responses without accessing the internet."""

    session = MagicMock()
    response = MagicMock()

    session.__enter__.return_value = session

    session.get.return_value.__enter__.return_value = response

    monkeypatch.setattr(
        repd,
        "create_session",
        Mock(return_value=session)
    )

    return session, response

def test_successful_download(
    sample_dataframe,
    source_config,
    mock_http
):
    """Download and validate a new source file."""

    config, raw_directory = source_config
    session, response = mock_http

    csv_content = sample_dataframe.to_csv(
        index=False
    ).encode(config["encoding"])

    response.iter_content.return_value = [csv_content]

    result = repd.ingest_repd()

    assert result.exists()
    assert result.read_bytes() == csv_content

    session.get.assert_called_once_with(
        config["url"],
        timeout=config["timeout"],
        stream=True
    )

    response.raise_for_status.assert_called_once()

    metadata = json.loads(
        result.with_suffix(".metadata.json").read_text()
    )

    assert metadata["downloaded_this_run"] is True
    assert metadata["row_count"] == 2
    assert not result.with_suffix(".tmp").exists()

def test_forced_download(
    sample_dataframe,
    source_config,
    mock_http
):
    """Refresh an existing source file when forced."""

    config, raw_directory = source_config
    session, response = mock_http

    file_path = raw_directory / config["filename"]

    file_path.write_text(
        "old_data",
        encoding=config["encoding"]
    )

    csv_content = sample_dataframe.to_csv(
        index=False
    ).encode(config["encoding"])

    response.iter_content.return_value = [csv_content]

    result = repd.ingest_repd(force=True)

    assert result == file_path
    assert result.read_bytes() == csv_content

    session.get.assert_called_once()

def test_http_failure(
    source_config,
    mock_http
):
    """Handle an unsuccessful HTTP request."""

    config, raw_directory = source_config
    session, response = mock_http

    response.raise_for_status.side_effect = (
        requests.HTTPError("503 Service Unavailable")
    )

    with pytest.raises(requests.HTTPError):
        repd.ingest_repd()

    file_path = raw_directory / config["filename"]

    assert not file_path.exists()
    assert not file_path.with_suffix(".tmp").exists()
    assert not file_path.with_suffix(".metadata.json").exists()

def test_invalid_download_preserves_existing_file(
    sample_dataframe,
    source_config,
    mock_http
):
    """Protect existing data from invalid replacements."""

    config, raw_directory = source_config
    session, response = mock_http

    file_path = raw_directory / config["filename"]

    sample_dataframe.to_csv(
        file_path,
        index=False,
        encoding=config["encoding"]
    )

    original_content = file_path.read_bytes()

    response.iter_content.return_value = [
        b"invalid_column\ninvalid_value\n"
    ]

    with pytest.raises(
        ValueError,
        match="Missing required columns"
    ):
        repd.ingest_repd(force=True)

    assert file_path.read_bytes() == original_content
    assert not file_path.with_suffix(".tmp").exists()

def test_retry_configuration():
    """Verify HTTP retry settings."""

    with repd.create_session() as session:

        adapter = session.get_adapter("https://")
        retry = adapter.max_retries

        assert retry.total == 3
        assert retry.backoff_factor == 2

        assert set(retry.status_forcelist) == {
            429, 500, 502, 503, 504
        }

        assert "GET" in retry.allowed_methods
        assert retry.respect_retry_after_header is True

