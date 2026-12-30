import copy
import hashlib
import json

from datetime import date, timedelta
from unittest.mock import Mock, patch

import pandas as pd
import pytest
import requests

from greengrid.ingestion import prices


# ============================================================
# 1. FIXTURES
# ============================================================

@pytest.fixture
def config(tmp_path):

    return {
        "name": "Market Index Data",
        "provider": "Elexon",
        "dataset": "MID",
        "url": (
            "https://data.elexon.co.uk"
            "/bmrs/api/v1/datasets/MID/stream"
        ),
        "raw_directory": str(tmp_path / "prices"),
        "timeout": 60,
        "batch_days": 31,
        "settlement_timezone": "Europe/London",
        "storage_timezone": "UTC",
        "required_columns": [
            "dataset",
            "startTime",
            "dataProvider",
            "settlementDate",
            "settlementPeriod",
            "price",
            "volume",
        ],
        "data_providers": [
            "APXMIDP",
            "N2EXMIDP",
        ],
        "units": {
            "price": "GBP/MWh",
            "volume": "MWh",
        },
        "quality": {
            "allow_negative_prices": True,
            "allow_zero_volume": True,
            "allow_missing_provider_records": True,
            "allow_negative_volume": False,
        },
    }


@pytest.fixture
def settlement_date():

    return date(2025, 1, 1)


@pytest.fixture
def valid_record():

    return {
        "dataset": "MID",
        "startTime": "2025-01-01T00:00:00Z",
        "dataProvider": "APXMIDP",
        "settlementDate": "2025-01-01",
        "settlementPeriod": 1,
        "price": 75.50,
        "volume": 1200.0,
    }


def make_complete_payload(
    start_date,
    end_date,
):

    calendar = prices.build_settlement_calendar(
        start_date,
        end_date,
    )

    records = []

    for settlement_date, period, timestamp in zip(
        calendar["settlementDate"].tolist(),
        calendar["settlementPeriod"].tolist(),
        calendar["timestamp"].tolist(),
        strict=True,
    ):

        for provider in [
            "APXMIDP",
            "N2EXMIDP",
        ]:

            active = provider == "APXMIDP"

            records.append({
                "dataset": "MID",
                "startTime": timestamp.strftime(
                    "%Y-%m-%dT%H:%M:%SZ"
                ),
                "dataProvider": provider,
                "settlementDate": settlement_date,
                "settlementPeriod": period,
                "price": 75.50 if active else 0.0,
                "volume": 1200.0 if active else 0.0,
            })

    return records


@pytest.fixture
def complete_payload(settlement_date):

    return make_complete_payload(
        settlement_date,
        settlement_date,
    )


def make_response(payload):

    response = Mock(
        spec=requests.Response
    )

    response.ok = True
    response.status_code = 200

    response.content = json.dumps(
        payload
    ).encode("utf-8")

    response.elapsed = timedelta(
        milliseconds=100
    )

    response.raise_for_status.return_value = None

    return response


@pytest.fixture
def mock_session(complete_payload):

    session = Mock(
        spec=requests.Session
    )

    session.get.return_value = make_response(
        complete_payload
    )

    return session


def validate(
    payload,
    config,
    settlement_date,
):

    return prices.validate_payload(
        payload,
        config,
        settlement_date,
        settlement_date,
    )


# ============================================================
# 2. BATCH GENERATION
# ============================================================

def test_generate_single_day_batch():

    result = list(
        prices.generate_batches(
            "2025-01-01",
            "2025-01-01",
            31,
        )
    )

    assert result == [
        (
            date(2025, 1, 1),
            date(2025, 1, 1),
        )
    ]


def test_generate_multiple_batches():

    result = list(
        prices.generate_batches(
            "2025-01-01",
            "2025-03-05",
            31,
        )
    )

    assert result == [
        (
            date(2025, 1, 1),
            date(2025, 1, 31),
        ),
        (
            date(2025, 2, 1),
            date(2025, 3, 3),
        ),
        (
            date(2025, 3, 4),
            date(2025, 3, 5),
        ),
    ]


def test_generate_batches_no_gaps():

    result = list(
        prices.generate_batches(
            "2025-01-01",
            "2025-12-31",
            31,
        )
    )

    for previous, current in zip(
        result,
        result[1:],
    ):

        assert (
            previous[1] + timedelta(days=1)
            == current[0]
        )


def test_generate_batches_invalid_date_range():

    with pytest.raises(
        ValueError,
        match="Start date",
    ):

        list(
            prices.generate_batches(
                "2025-02-01",
                "2025-01-01",
                31,
            )
        )


@pytest.mark.parametrize(
    "batch_days",
    [0, -1, -31],
)
def test_generate_batches_invalid_batch_size(
    batch_days,
):

    with pytest.raises(
        ValueError,
        match="Batch size",
    ):

        list(
            prices.generate_batches(
                "2025-01-01",
                "2025-01-31",
                batch_days,
            )
        )


# ============================================================
# 3. SETTLEMENT CALENDAR
# ============================================================

@pytest.mark.parametrize(
    "day, expected_periods",
    [
        (date(2025, 1, 1), 48),
        (date(2025, 3, 30), 46),
        (date(2025, 7, 15), 48),
        (date(2025, 10, 26), 50),
    ],
)
def test_settlement_calendar_period_counts(
    day,
    expected_periods,
):

    calendar = prices.build_settlement_calendar(
        day,
        day,
    )

    assert len(calendar) == expected_periods

    assert calendar["settlementPeriod"].tolist() == (
        list(range(1, expected_periods + 1))
    )

    assert calendar["timestamp"].is_unique

    assert (
        calendar["settlementDate"]
        .eq(day.isoformat())
        .all()
    )


def test_settlement_calendar_full_year():

    calendar = prices.build_settlement_calendar(
        date(2025, 1, 1),
        date(2025, 12, 31),
    )

    assert len(calendar) == 17520

    assert calendar["timestamp"].is_unique


def test_settlement_calendar_invalid_range():

    with pytest.raises(
        ValueError,
        match="Start date",
    ):

        prices.build_settlement_calendar(
            date(2025, 2, 1),
            date(2025, 1, 1),
        )


@pytest.mark.parametrize(
    "day, expected_from, expected_to",
    [
        (
            date(2025, 1, 1),
            "2025-01-01T00:00:00Z",
            "2025-01-01T23:30:00Z",
        ),
        (
            date(2025, 3, 30),
            "2025-03-30T00:00:00Z",
            "2025-03-30T22:30:00Z",
        ),
        (
            date(2025, 7, 15),
            "2025-07-14T23:00:00Z",
            "2025-07-15T22:30:00Z",
        ),
        (
            date(2025, 10, 26),
            "2025-10-25T23:00:00Z",
            "2025-10-26T23:30:00Z",
        ),
    ],
)
def test_request_parameters(
    day,
    expected_from,
    expected_to,
):

    result = prices.build_request_parameters(
        day,
        day,
    )

    assert result == {
        "from": expected_from,
        "to": expected_to,
    }


# ============================================================
# 4. NUMERIC VALIDATION
# ============================================================

@pytest.mark.parametrize(
    "value",
    [0, 10, -15, 75.50],
)
def test_validate_numeric_valid(value):

    assert prices.validate_numeric(
        value,
        "price",
        1,
    ) == float(value)


@pytest.mark.parametrize(
    "value",
    [
        None,
        True,
        False,
        "75.50",
        [],
        {},
    ],
)
def test_validate_numeric_invalid_type(value):

    with pytest.raises(
        ValueError,
        match="invalid price",
    ):

        prices.validate_numeric(
            value,
            "price",
            1,
        )


@pytest.mark.parametrize(
    "value",
    [
        float("nan"),
        float("inf"),
        float("-inf"),
    ],
)
def test_validate_numeric_non_finite(value):

    with pytest.raises(
        ValueError,
        match="non-finite",
    ):

        prices.validate_numeric(
            value,
            "price",
            1,
        )


# ============================================================
# 5. PAYLOAD STRUCTURE
# ============================================================

def test_validate_complete_payload(
    complete_payload,
    config,
    settlement_date,
):

    result = validate(
        complete_payload,
        config,
        settlement_date,
    )

    assert result["row_count"] == 96
    assert result["expected_records"] == 96
    assert result["unique_business_keys"] == 96

    assert result["record_completeness_pct"] == 100
    assert result["active_price_coverage_pct"] == 100

    assert result["missing_provider_records"] == 0
    assert result["missing_settlement_periods"] == 0

    assert result["zero_volumes"] == 48
    assert result["exact_duplicates"] == 0

    assert result["schema_validation"] == "passed"
    assert result["timestamp_validation"] == "passed"
    assert result["numeric_validation"] == "passed"


@pytest.mark.parametrize(
    "payload",
    [
        None,
        {},
        "invalid",
        123,
    ],
)
def test_invalid_payload_type(
    payload,
    config,
    settlement_date,
):

    with pytest.raises(
        ValueError,
        match="JSON array",
    ):

        validate(
            payload,
            config,
            settlement_date,
        )


def test_invalid_record_type(
    config,
    settlement_date,
):

    with pytest.raises(
        ValueError,
        match="expected an object",
    ):

        validate(
            ["invalid record"],
            config,
            settlement_date,
        )


@pytest.mark.parametrize(
    "column",
    [
        "dataset",
        "startTime",
        "dataProvider",
        "settlementDate",
        "settlementPeriod",
        "price",
        "volume",
    ],
)
def test_missing_required_column(
    column,
    valid_record,
    config,
    settlement_date,
):

    del valid_record[column]

    with pytest.raises(
        ValueError,
        match="missing columns",
    ):

        validate(
            [valid_record],
            config,
            settlement_date,
        )


@pytest.mark.parametrize(
    "column",
    [
        "startTime",
        "price",
        "volume",
        "dataProvider",
    ],
)
def test_null_required_value(
    column,
    valid_record,
    config,
    settlement_date,
):

    valid_record[column] = None

    with pytest.raises(
        ValueError,
        match="null values",
    ):

        validate(
            [valid_record],
            config,
            settlement_date,
        )


def test_unexpected_dataset(
    valid_record,
    config,
    settlement_date,
):

    valid_record["dataset"] = "AGWS"

    with pytest.raises(
        ValueError,
        match="unexpected dataset",
    ):

        validate(
            [valid_record],
            config,
            settlement_date,
        )


def test_unknown_provider(
    valid_record,
    config,
    settlement_date,
):

    valid_record["dataProvider"] = "UNKNOWN"

    with pytest.raises(
        ValueError,
        match="unknown data provider",
    ):

        validate(
            [valid_record],
            config,
            settlement_date,
        )


# ============================================================
# 6. TIMESTAMP AND SETTLEMENT VALIDATION
# ============================================================

@pytest.mark.parametrize(
    "timestamp",
    [
        "invalid",
        "2025-01-01T00:00:00",
        "NaT",
    ],
)
def test_invalid_start_timestamp(
    timestamp,
    valid_record,
    config,
    settlement_date,
):

    valid_record["startTime"] = timestamp

    with pytest.raises(
        ValueError,
        match="invalid start timestamp",
    ):

        validate(
            [valid_record],
            config,
            settlement_date,
        )


def test_settlement_timestamp_mismatch(
    valid_record,
    config,
    settlement_date,
):

    valid_record["startTime"] = (
        "2025-01-01T00:30:00Z"
    )

    with pytest.raises(
        ValueError,
        match="settlement timestamp mismatch",
    ):

        validate(
            [valid_record],
            config,
            settlement_date,
        )


@pytest.mark.parametrize(
    "period",
    [
        0,
        51,
        -1,
        True,
        "1",
        1.5,
    ],
)
def test_invalid_settlement_period(
    period,
    valid_record,
    config,
    settlement_date,
):

    valid_record["settlementPeriod"] = period

    with pytest.raises(
        ValueError,
        match="invalid settlement period",
    ):

        validate(
            [valid_record],
            config,
            settlement_date,
        )


@pytest.mark.parametrize(
    "invalid_date",
    [
        "invalid",
        "2025-02-30",
        20250101,
    ],
)
def test_invalid_settlement_date(
    invalid_date,
    valid_record,
    config,
    settlement_date,
):

    valid_record["settlementDate"] = invalid_date

    with pytest.raises(
        ValueError,
        match="invalid settlement date",
    ):

        validate(
            [valid_record],
            config,
            settlement_date,
        )


def test_record_outside_requested_window(
    valid_record,
    config,
    settlement_date,
):

    valid_record["settlementDate"] = "2025-01-02"

    valid_record["startTime"] = (
        "2025-01-02T00:00:00Z"
    )

    with pytest.raises(
        ValueError,
        match="outside the expected calendar",
    ):

        validate(
            [valid_record],
            config,
            settlement_date,
        )


@pytest.mark.parametrize(
    "day, expected_records",
    [
        (date(2025, 3, 30), 92),
        (date(2025, 10, 26), 100),
    ],
)
def test_dst_payload_validation(
    day,
    expected_records,
    config,
):

    payload = make_complete_payload(
        day,
        day,
    )

    result = validate(
        payload,
        config,
        day,
    )

    assert result["row_count"] == expected_records

    assert result["record_completeness_pct"] == 100

    assert result["active_price_coverage_pct"] == 100


# ============================================================
# 7. PRICE AND VOLUME BUSINESS RULES
# ============================================================

def test_negative_price_is_valid(
    valid_record,
    config,
    settlement_date,
):

    valid_record["price"] = -25.50

    result = validate(
        [valid_record],
        config,
        settlement_date,
    )

    assert result["negative_prices"] == 1

    assert result["active_settlement_periods"] == 1


def test_negative_price_disallowed(
    valid_record,
    config,
    settlement_date,
):

    config["quality"][
        "allow_negative_prices"
    ] = False

    valid_record["price"] = -25.50

    with pytest.raises(
        ValueError,
        match="negative price",
    ):

        validate(
            [valid_record],
            config,
            settlement_date,
        )


def test_negative_volume_rejected(
    valid_record,
    config,
    settlement_date,
):

    valid_record["volume"] = -100

    with pytest.raises(
        ValueError,
        match="negative volume",
    ):

        validate(
            [valid_record],
            config,
            settlement_date,
        )


def test_zero_price_positive_volume(
    valid_record,
    config,
    settlement_date,
):

    valid_record["price"] = 0.0

    result = validate(
        [valid_record],
        config,
        settlement_date,
    )

    assert result["zero_price_positive_volume"] == 1

    assert result["active_settlement_periods"] == 1


def test_zero_price_zero_volume(
    valid_record,
    config,
    settlement_date,
):

    valid_record["price"] = 0.0
    valid_record["volume"] = 0.0

    result = validate(
        [valid_record],
        config,
        settlement_date,
    )

    assert result["zero_prices"] == 1
    assert result["zero_volumes"] == 1
    assert result["active_settlement_periods"] == 0


def test_nonzero_price_zero_volume(
    valid_record,
    config,
    settlement_date,
):

    valid_record["volume"] = 0.0

    result = validate(
        [valid_record],
        config,
        settlement_date,
    )

    assert result["nonzero_price_zero_volume"] == 1

    assert result["active_settlement_periods"] == 0


def test_zero_volume_disallowed(
    valid_record,
    config,
    settlement_date,
):

    config["quality"][
        "allow_zero_volume"
    ] = False

    valid_record["volume"] = 0.0

    with pytest.raises(
        ValueError,
        match="zero volume",
    ):

        validate(
            [valid_record],
            config,
            settlement_date,
        )


def test_n2ex_positive_volume(
    valid_record,
    config,
    settlement_date,
):

    valid_record["dataProvider"] = "N2EXMIDP"

    valid_record["price"] = 68.11
    valid_record["volume"] = 47.5

    result = validate(
        [valid_record],
        config,
        settlement_date,
    )

    assert result["provider_summary"][
        "N2EXMIDP"
    ]["active_records"] == 1

    assert result["active_settlement_periods"] == 1


# ============================================================
# 8. COVERAGE AND DUPLICATE DETECTION
# ============================================================

def test_missing_provider_record(
    complete_payload,
    config,
    settlement_date,
):

    payload = [
        record
        for record in complete_payload
        if not (
            record["settlementPeriod"] == 1
            and record["dataProvider"] == "N2EXMIDP"
        )
    ]

    result = validate(
        payload,
        config,
        settlement_date,
    )

    assert result["missing_provider_records"] == 1

    assert result["missing_settlement_periods"] == 0

    assert result["active_price_coverage_pct"] == 100

    assert result["record_completeness_pct"] == (
        pytest.approx(95 / 96 * 100)
    )


def test_missing_provider_records_disallowed(
    valid_record,
    config,
    settlement_date,
):

    config["quality"][
        "allow_missing_provider_records"
    ] = False

    with pytest.raises(
        ValueError,
        match="Missing provider records",
    ):

        validate(
            [valid_record],
            config,
            settlement_date,
        )


def test_missing_entire_settlement_period(
    complete_payload,
    config,
    settlement_date,
):

    payload = [
        record
        for record in complete_payload
        if record["settlementPeriod"] != 1
    ]

    result = validate(
        payload,
        config,
        settlement_date,
    )

    assert result["missing_provider_records"] == 2

    assert result["missing_settlement_periods"] == 1

    assert result["periods_without_active_price"] == 1


def test_complete_records_without_active_price(
    complete_payload,
    config,
    settlement_date,
):

    for record in complete_payload:

        if record["settlementPeriod"] == 1:

            record["price"] = 0.0
            record["volume"] = 0.0

    result = validate(
        complete_payload,
        config,
        settlement_date,
    )

    assert result["record_completeness_pct"] == 100

    assert result["active_settlement_periods"] == 47

    assert result["periods_without_active_price"] == 1

    assert result["active_price_coverage_pct"] == (
        pytest.approx(47 / 48 * 100)
    )


def test_exact_duplicate_detection(
    complete_payload,
    config,
    settlement_date,
):

    payload = complete_payload + [
        copy.deepcopy(complete_payload[0])
    ]

    result = validate(
        payload,
        config,
        settlement_date,
    )

    assert result["row_count"] == 97

    assert result["unique_business_keys"] == 96

    assert result["exact_duplicates"] == 1

    assert result["repeated_business_keys"] == 1

    assert result["conflicting_business_keys"] == 0

    assert result["record_completeness_pct"] == 100


def test_conflicting_business_key(
    complete_payload,
    config,
    settlement_date,
):

    conflicting_record = copy.deepcopy(
        complete_payload[0]
    )

    conflicting_record["price"] = 150.0

    payload = complete_payload + [
        conflicting_record
    ]

    result = validate(
        payload,
        config,
        settlement_date,
    )

    assert result["exact_duplicates"] == 0

    assert result["repeated_business_keys"] == 1

    assert result["conflicting_business_keys"] == 1


def test_empty_response(
    config,
    settlement_date,
):

    result = validate(
        [],
        config,
        settlement_date,
    )

    assert result["empty_response"] is True

    assert result["row_count"] == 0

    assert result["missing_provider_records"] == 96

    assert result["missing_settlement_periods"] == 48

    assert result["record_completeness_pct"] == 0

    assert result["active_price_coverage_pct"] == 0


# ============================================================
# 9. ATOMIC FILE WRITING
# ============================================================

def test_atomic_write(tmp_path):

    path = tmp_path / "sample.json"

    prices.atomic_write(
        path,
        b'{"status": "success"}',
    )

    assert path.read_bytes() == (
        b'{"status": "success"}'
    )

    assert not path.with_suffix(
        ".json.tmp"
    ).exists()


def test_atomic_write_replaces_existing_file(
    tmp_path,
):

    path = tmp_path / "sample.json"

    path.write_bytes(b"original")

    prices.atomic_write(
        path,
        b"updated",
    )

    assert path.read_bytes() == b"updated"


# ============================================================
# 10. BATCH INGESTION
# ============================================================

def test_ingest_batch_creates_files(
    config,
    settlement_date,
    mock_session,
):

    path = prices.ingest_batch(
        settlement_date,
        settlement_date,
        config,
        mock_session,
    )

    metadata_path = path.with_suffix(
        ".metadata.json"
    )

    assert path.exists()

    assert metadata_path.exists()

    assert path.name == (
        "mid_20250101_20250101.json"
    )

    assert path.read_bytes() == (
        mock_session.get.return_value.content
    )

    metadata = json.loads(
        metadata_path.read_text(
            encoding="utf-8"
        )
    )

    assert metadata["row_count"] == 96

    assert metadata["expected_records"] == 96

    assert metadata["dataset"] == "MID"

    assert metadata["filename"] == path.name

    assert metadata["file_size_bytes"] == (
        len(path.read_bytes())
    )

    assert metadata["sha256"] == (
        hashlib.sha256(
            path.read_bytes()
        ).hexdigest()
    )

    assert metadata["record_completeness_pct"] == 100

    assert metadata["active_price_coverage_pct"] == 100

    assert metadata["ingested_at_utc"]

    mock_session.get.assert_called_once_with(
        config["url"],
        params={
            "from": "2025-01-01T00:00:00Z",
            "to": "2025-01-01T23:30:00Z",
        },
        timeout=60,
    )


def test_ingest_batch_reuses_cache(
    config,
    settlement_date,
    mock_session,
):

    first_path = prices.ingest_batch(
        settlement_date,
        settlement_date,
        config,
        mock_session,
    )

    metadata_path = first_path.with_suffix(
        ".metadata.json"
    )

    original_metadata = (
        metadata_path.read_bytes()
    )

    second_path = prices.ingest_batch(
        settlement_date,
        settlement_date,
        config,
        mock_session,
    )

    assert first_path == second_path

    assert mock_session.get.call_count == 1

    assert metadata_path.read_bytes() == (
        original_metadata
    )


def test_ingest_batch_force_refresh(
    config,
    settlement_date,
    mock_session,
    complete_payload,
):

    path = prices.ingest_batch(
        settlement_date,
        settlement_date,
        config,
        mock_session,
    )

    original_bytes = path.read_bytes()

    complete_payload[0]["price"] = 150.0

    mock_session.get.return_value = make_response(
        complete_payload
    )

    refreshed_path = prices.ingest_batch(
        settlement_date,
        settlement_date,
        config,
        mock_session,
        force=True,
    )

    assert refreshed_path == path

    assert mock_session.get.call_count == 2

    assert path.read_bytes() != original_bytes

    refreshed_payload = json.loads(
        path.read_bytes()
    )

    assert refreshed_payload[0]["price"] == 150.0


def test_ingest_batch_http_error(
    config,
    settlement_date,
    mock_session,
):

    response = mock_session.get.return_value

    response.ok = False
    response.status_code = 500
    response.text = "Internal server error"

    response.raise_for_status.side_effect = (
        requests.HTTPError("HTTP 500")
    )

    with pytest.raises(requests.HTTPError):

        prices.ingest_batch(
            settlement_date,
            settlement_date,
            config,
            mock_session,
        )


def test_invalid_payload_not_saved(
    config,
    settlement_date,
    mock_session,
):

    mock_session.get.return_value = make_response(
        {"invalid": "payload"}
    )

    with pytest.raises(
        ValueError,
        match="JSON array",
    ):

        prices.ingest_batch(
            settlement_date,
            settlement_date,
            config,
            mock_session,
        )

    from pathlib import Path

    directory = Path(
        config["raw_directory"]
    )

    assert not list(directory.glob("*.json"))


def test_failed_refresh_preserves_existing_data(
    config,
    settlement_date,
    mock_session,
):

    path = prices.ingest_batch(
        settlement_date,
        settlement_date,
        config,
        mock_session,
    )

    metadata_path = path.with_suffix(
        ".metadata.json"
    )

    original_data = path.read_bytes()

    original_metadata = (
        metadata_path.read_bytes()
    )

    mock_session.get.return_value = make_response(
        {"invalid": "payload"}
    )

    with pytest.raises(ValueError):

        prices.ingest_batch(
            settlement_date,
            settlement_date,
            config,
            mock_session,
            force=True,
        )

    assert path.read_bytes() == original_data

    assert metadata_path.read_bytes() == (
        original_metadata
    )


# ============================================================
# 11. CACHED BATCH INTEGRITY
# ============================================================

def test_cached_batch_checksum_mismatch(
    config,
    settlement_date,
    mock_session,
):

    path = prices.ingest_batch(
        settlement_date,
        settlement_date,
        config,
        mock_session,
    )

    path.write_bytes(b"corrupted data")

    with pytest.raises(
        ValueError,
        match="Checksum mismatch",
    ):

        prices.ingest_batch(
            settlement_date,
            settlement_date,
            config,
            mock_session,
        )

    assert mock_session.get.call_count == 1


def test_cached_batch_missing_metadata(
    config,
    settlement_date,
    mock_session,
):

    path = prices.ingest_batch(
        settlement_date,
        settlement_date,
        config,
        mock_session,
    )

    path.with_suffix(
        ".metadata.json"
    ).unlink()

    with pytest.raises(
        FileNotFoundError,
        match="Missing metadata",
    ):

        prices.ingest_batch(
            settlement_date,
            settlement_date,
            config,
            mock_session,
        )


@pytest.mark.parametrize(
    "field, invalid_value, expected_error",
    [
        (
            "file_size_bytes",
            0,
            "File size mismatch",
        ),
        (
            "filename",
            "wrong.json",
            "filename mismatch",
        ),
        (
            "request_parameters",
            {},
            "request parameters mismatch",
        ),
        (
            "source_url",
            "https://example.com",
            "source URL mismatch",
        ),
        (
            "row_count",
            999,
            "row count mismatch",
        ),
    ],
)
def test_cached_metadata_validation(
    field,
    invalid_value,
    expected_error,
    config,
    settlement_date,
    mock_session,
):

    path = prices.ingest_batch(
        settlement_date,
        settlement_date,
        config,
        mock_session,
    )

    metadata_path = path.with_suffix(
        ".metadata.json"
    )

    metadata = json.loads(
        metadata_path.read_text(
            encoding="utf-8"
        )
    )

    metadata[field] = invalid_value

    metadata_path.write_text(
        json.dumps(metadata),
        encoding="utf-8",
    )

    with pytest.raises(
        ValueError,
        match=expected_error,
    ):

        prices.ingest_batch(
            settlement_date,
            settlement_date,
            config,
            mock_session,
        )


# ============================================================
# 12. HISTORICAL INGESTION CONTROLLER
# ============================================================

def test_ingest_prices_multiple_batches(
    config,
    tmp_path,
):

    config["batch_days"] = 2

    first_path = tmp_path / "batch_1.json"

    second_path = tmp_path / "batch_2.json"

    with (
        patch.object(
            prices,
            "load_config",
            return_value={
                "sources": {
                    "prices": config,
                },
            },
        ),
        patch.object(
            prices,
            "create_session",
        ) as session_factory,
        patch.object(
            prices,
            "ingest_batch",
            side_effect=[
                first_path,
                second_path,
            ],
        ) as mock_ingest,
    ):

        result = prices.ingest_prices(
            "2025-01-01",
            "2025-01-04",
        )

        assert result == [
            first_path,
            second_path,
        ]

        assert mock_ingest.call_count == 2

        calls = mock_ingest.call_args_list

        assert calls[0].kwargs["start_date"] == (
            date(2025, 1, 1)
        )

        assert calls[0].kwargs["end_date"] == (
            date(2025, 1, 2)
        )

        assert calls[1].kwargs["start_date"] == (
            date(2025, 1, 3)
        )

        assert calls[1].kwargs["end_date"] == (
            date(2025, 1, 4)
        )

        session_factory.assert_called_once()


def test_ingest_prices_propagates_force(
    config,
    tmp_path,
):

    with (
        patch.object(
            prices,
            "load_config",
            return_value={
                "sources": {
                    "prices": config,
                },
            },
        ),
        patch.object(
            prices,
            "create_session",
        ),
        patch.object(
            prices,
            "ingest_batch",
            return_value=tmp_path / "batch.json",
        ) as mock_ingest,
    ):

        prices.ingest_prices(
            "2025-01-01",
            "2025-01-01",
            force=True,
        )

        assert (
            mock_ingest.call_args.kwargs["force"]
            is True
        )