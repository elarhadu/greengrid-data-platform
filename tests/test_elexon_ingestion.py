import hashlib
import json

from datetime import datetime, timezone, timedelta
from unittest.mock import Mock, MagicMock

import pytest
import requests

from greengrid.ingestion import elexon


REQUIRED_COLUMNS = [
    "dataset",
    "documentId",
    "documentRevisionNumber",
    "publishTime",
    "businessType",
    "psrType",
    "quantity",
    "startTime",
    "settlementDate",
    "settlementPeriod"
]


@pytest.fixture
def sample_payload():
    """Provide synthetic Elexon generation records."""

    return [
        {
            "dataset": "AGWS",
            "documentId": "TEST-001",
            "documentRevisionNumber": 1,
            "publishTime": "2026-10-01T12:30:00Z",
            "businessType": "Wind generation",
            "psrType": "Wind Onshore",
            "quantity": 5200.0,
            "startTime": "2026-10-01T10:00:00Z",
            "settlementDate": "2026-10-01",
            "settlementPeriod": 23
        },
        {
            "dataset": "AGWS",
            "documentId": "TEST-001",
            "documentRevisionNumber": 1,
            "publishTime": "2026-10-01T12:30:00Z",
            "businessType": "Solar generation",
            "psrType": "Solar",
            "quantity": 3500.0,
            "startTime": "2026-10-01T10:00:00Z",
            "settlementDate": "2026-10-01",
            "settlementPeriod": 23
        }
    ]


@pytest.fixture
def source_config(tmp_path, monkeypatch):
    """Isolate tests from the real project data."""

    config = {
        "name": "Test Elexon AGWS",
        "provider": "Elexon",
        "dataset": "AGWS",
        "url": "https://example.com/agws/stream",
        "raw_directory": "raw/elexon",
        "timeout": 60,
        "batch_days": 7,
        "required_columns": REQUIRED_COLUMNS
    }

    monkeypatch.setattr(
        elexon,
        "ROOT_DIR",
        tmp_path
    )

    monkeypatch.setattr(
        elexon,
        "load_config",
        lambda: {"sources": {"elexon": config}}
    )

    return config


@pytest.fixture
def mock_http(monkeypatch):
    """Simulate HTTP requests without internet access."""

    session = MagicMock()
    response = MagicMock()

    session.__enter__.return_value = session
    session.get.return_value = response

    monkeypatch.setattr(
        elexon,
        "create_session",
        Mock(return_value=session)
    )

    return session, response


@pytest.fixture
def batch_window():
    """Provide a standard seven-day extraction window."""

    return (
        elexon.parse_datetime("2026-10-01"),
        elexon.parse_datetime("2026-10-08")
    )


# ==========================================
# DATE PARSING AND FORMATTING
# ==========================================


def test_parse_date():
    result = elexon.parse_datetime("2026-10-01")

    assert result == datetime(
        2026, 10, 1,
        tzinfo=timezone.utc
    )


def test_parse_utc_datetime():
    result = elexon.parse_datetime(
        "2026-10-01T12:30:00Z"
    )

    assert result.hour == 12
    assert result.minute == 30
    assert result.tzinfo == timezone.utc


def test_parse_timezone_offset():
    result = elexon.parse_datetime(
        "2026-10-01T12:00:00+01:00"
    )

    assert result.hour == 11
    assert result.tzinfo == timezone.utc


def test_format_datetime():
    value = datetime(
        2026, 10, 1,
        tzinfo=timezone.utc
    )

    assert elexon.format_datetime(value) == (
        "2026-10-01T00:00:00Z"
    )


# ==========================================
# BATCH GENERATION
# ==========================================


def test_exact_batches():
    start = elexon.parse_datetime("2026-10-01")
    end = elexon.parse_datetime("2026-10-15")

    batches = list(
        elexon.generate_batches(start, end, 7)
    )

    assert len(batches) == 2
    assert batches[0][0] == start
    assert batches[-1][1] == end
    assert batches[0][1] == batches[1][0]


def test_partial_final_batch():
    start = elexon.parse_datetime("2026-10-01")
    end = elexon.parse_datetime("2026-10-18")

    batches = list(
        elexon.generate_batches(start, end, 7)
    )

    assert len(batches) == 3

    assert (
        batches[-1][1] - batches[-1][0]
    ) == timedelta(days=3)


def test_invalid_date_range():
    start = elexon.parse_datetime("2026-10-15")
    end = elexon.parse_datetime("2026-10-01")

    with pytest.raises(
        ValueError,
        match="Start date must precede end date"
    ):
        list(
            elexon.generate_batches(start, end, 7)
        )


def test_invalid_batch_size():
    start = elexon.parse_datetime("2026-10-01")
    end = elexon.parse_datetime("2026-10-15")

    with pytest.raises(
        ValueError,
        match="Batch size must be positive"
    ):
        list(
            elexon.generate_batches(start, end, 0)
        )


# ==========================================
# PAYLOAD VALIDATION
# ==========================================


def test_valid_payload(sample_payload):
    elexon.validate_payload(
        sample_payload,
        REQUIRED_COLUMNS
    )


def test_missing_required_field(sample_payload):
    del sample_payload[0]["quantity"]

    with pytest.raises(
        ValueError,
        match="missing columns"
    ):
        elexon.validate_payload(
            sample_payload,
            REQUIRED_COLUMNS
        )


def test_invalid_payload_type():
    with pytest.raises(
        ValueError,
        match="Expected a JSON array"
    ):
        elexon.validate_payload(
            {"data": []},
            REQUIRED_COLUMNS
        )


def test_invalid_record_type():
    with pytest.raises(
        ValueError,
        match="Invalid record"
    ):
        elexon.validate_payload(
            ["invalid record"],
            REQUIRED_COLUMNS
        )


def test_additional_fields(sample_payload):
    sample_payload[0]["extraField"] = "test"

    elexon.validate_payload(
        sample_payload,
        REQUIRED_COLUMNS
    )


# ==========================================
# DOWNLOAD AND METADATA
# ==========================================


def test_successful_download(
    sample_payload,
    source_config,
    mock_http,
    batch_window
):
    session, response = mock_http
    start, end = batch_window

    content = json.dumps(sample_payload).encode("utf-8")

    response.content = content

    result = elexon.ingest_batch(
        start,
        end,
        source_config
    )

    assert result.exists()
    assert result.read_bytes() == content

    session.get.assert_called_once_with(
        source_config["url"],
        params={
            "publishDateTimeFrom": "2026-10-01T00:00:00Z",
            "publishDateTimeTo": "2026-10-08T00:00:00Z"
        },
        timeout=60
    )

    response.raise_for_status.assert_called_once()

    assert not result.with_suffix(".tmp").exists()


def test_metadata_generation(
    sample_payload,
    source_config,
    mock_http,
    batch_window
):
    session, response = mock_http
    start, end = batch_window

    response.content = json.dumps(
        sample_payload
    ).encode("utf-8")

    result = elexon.ingest_batch(
        start,
        end,
        source_config
    )

    metadata = json.loads(
        result.with_suffix(
            ".metadata.json"
        ).read_text()
    )

    assert metadata["row_count"] == 2
    assert metadata["dataset"] == "AGWS"
    assert metadata["downloaded_this_run"] is True
    assert metadata["schema_validation"] == "passed"
    assert metadata["empty_response"] is False

    assert metadata["sha256"] == hashlib.sha256(
        result.read_bytes()
    ).hexdigest()


# ==========================================
# REPEATED INGESTION
# ==========================================


def test_existing_batch_reuse(
    sample_payload,
    source_config,
    mock_http,
    batch_window
):
    session, response = mock_http
    start, end = batch_window

    response.content = json.dumps(
        sample_payload
    ).encode("utf-8")

    first = elexon.ingest_batch(
        start,
        end,
        source_config
    )

    second = elexon.ingest_batch(
        start,
        end,
        source_config
    )

    assert first == second
    assert session.get.call_count == 1

    metadata = json.loads(
        second.with_suffix(
            ".metadata.json"
        ).read_text()
    )

    assert metadata["downloaded_this_run"] is False


def test_forced_refresh(
    sample_payload,
    source_config,
    mock_http,
    batch_window
):
    session, response = mock_http
    start, end = batch_window

    response.content = json.dumps(
        sample_payload
    ).encode("utf-8")

    result = elexon.ingest_batch(
        start,
        end,
        source_config
    )

    original_content = result.read_bytes()

    sample_payload[0]["quantity"] = 6000.0

    response.content = json.dumps(
        sample_payload
    ).encode("utf-8")

    refreshed = elexon.ingest_batch(
        start,
        end,
        source_config,
        force=True
    )

    assert session.get.call_count == 2
    assert refreshed == result
    assert refreshed.read_bytes() != original_content

    records = json.loads(refreshed.read_text())

    assert records[0]["quantity"] == 6000.0


# ==========================================
# ERROR HANDLING
# ==========================================


def test_http_failure(
    source_config,
    mock_http,
    batch_window,
    tmp_path
):
    session, response = mock_http
    start, end = batch_window

    response.raise_for_status.side_effect = (
        requests.HTTPError("503 Service Unavailable")
    )

    with pytest.raises(requests.HTTPError):
        elexon.ingest_batch(
            start,
            end,
            source_config
        )

    raw_directory = (
        tmp_path / source_config["raw_directory"]
    )

    assert list(raw_directory.iterdir()) == []


def test_invalid_refresh_preserves_existing_data(
    sample_payload,
    source_config,
    mock_http,
    batch_window
):
    session, response = mock_http
    start, end = batch_window

    response.content = json.dumps(
        sample_payload
    ).encode("utf-8")

    result = elexon.ingest_batch(
        start,
        end,
        source_config
    )

    original_content = result.read_bytes()

    response.content = b'[{"invalid": true}]'

    with pytest.raises(
        ValueError,
        match="missing columns"
    ):
        elexon.ingest_batch(
            start,
            end,
            source_config,
            force=True
        )

    assert result.read_bytes() == original_content
    assert not result.with_suffix(".tmp").exists()


# ==========================================
# EMPTY RESPONSES
# ==========================================


def test_empty_response(
    source_config,
    mock_http,
    batch_window
):
    session, response = mock_http
    start, end = batch_window

    response.content = b"[]"

    result = elexon.ingest_batch(
        start,
        end,
        source_config
    )

    metadata = json.loads(
        result.with_suffix(
            ".metadata.json"
        ).read_text()
    )

    assert result.exists()
    assert metadata["row_count"] == 0
    assert metadata["empty_response"] is True


# ==========================================
# PIPELINE ORCHESTRATION
# ==========================================


def test_multiple_batch_ingestion(
    sample_payload,
    source_config,
    mock_http
):
    session, response = mock_http

    response.content = json.dumps(
        sample_payload
    ).encode("utf-8")

    results = elexon.ingest_elexon(
        start_date="2026-10-01",
        end_date="2026-10-15"
    )

    assert len(results) == 2
    assert session.get.call_count == 2

    assert all(
        file_path.exists()
        for file_path in results
    )

    assert results[0] != results[1]