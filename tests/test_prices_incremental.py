import hashlib
import json

from copy import deepcopy
from datetime import date, datetime, timezone
from pathlib import Path
from unittest.mock import Mock

import pytest

from greengrid.ingestion import prices_incremental as incremental

from greengrid.ingestion.prices import (
    build_request_parameters,
    build_settlement_calendar,
    validate_payload,
)

from greengrid.utils.config import load_config


# ============================================================
# 1. FIXTURES AND HELPERS
# ============================================================

@pytest.fixture
def config(tmp_path):

    settings = deepcopy(
        load_config()["sources"]["prices"]
    )

    settings["raw_directory"] = str(
        tmp_path / "raw"
    )

    settings["incremental"]["state_file"] = str(
        tmp_path / "state" / "prices_watermark.json"
    )

    settings["incremental"]["initial_watermark"] = (
        "2026-12-29T00:00:00Z"
    )

    settings["incremental"]["availability_lag_days"] = 1

    settings["incremental"]["overlap_days"] = 7

    return settings


@pytest.fixture
def controller_config(monkeypatch, config):

    monkeypatch.setattr(
        incremental,
        "load_config",
        lambda: {
            "sources": {
                "prices": config,
            },
        },
    )

    return config


def make_payload(
    config,
    start_date,
    end_date,
):

    calendar = build_settlement_calendar(
        start_date,
        end_date,
        config["settlement_timezone"],
    )

    timestamps: list[datetime] = (
        calendar["timestamp"].tolist()
    )

    settlement_dates: list[str] = (
        calendar["settlementDate"].tolist()
    )

    settlement_periods: list[int] = (
        calendar["settlementPeriod"].tolist()
    )

    payload = []

    for timestamp, settlement_date, settlement_period in zip(
        timestamps,
        settlement_dates,
        settlement_periods,
        strict=True,
    ):

        for provider in config["data_providers"]:

            active = provider == "APXMIDP"

            payload.append({
                "dataset": config["dataset"],
                "startTime": timestamp.strftime(
                    "%Y-%m-%dT%H:%M:%SZ"
                ),
                "dataProvider": provider,
                "settlementDate": settlement_date,
                "settlementPeriod": settlement_period,
                "price": 85.0 if active else 0.0,
                "volume": 1500.0 if active else 0.0,
            })

    return payload


def write_batch(
    config,
    start_date,
    end_date,
    payload=None,
):

    if payload is None:

        payload = make_payload(
            config,
            start_date,
            end_date,
        )

    directory = Path(
        config["raw_directory"]
    )

    directory.mkdir(
        parents=True,
        exist_ok=True,
    )

    filename = (
        f"mid_{start_date:%Y%m%d}_"
        f"{end_date:%Y%m%d}.json"
    )

    path = directory / filename

    raw_bytes = json.dumps(
        payload,
        allow_nan=False,
    ).encode("utf-8")

    metrics = validate_payload(
        payload,
        config,
        start_date,
        end_date,
    )

    metadata = {
        "source": config["name"],
        "provider": config["provider"],
        "dataset": config["dataset"],
        "source_url": config["url"],
        "request_parameters": build_request_parameters(
            start_date,
            end_date,
            config["settlement_timezone"],
        ),
        "settlement_start_date": (
            start_date.isoformat()
        ),
        "settlement_end_date": (
            end_date.isoformat()
        ),
        "settlement_timezone": (
            config["settlement_timezone"]
        ),
        "storage_timezone": (
            config["storage_timezone"]
        ),
        "data_providers": config["data_providers"],
        "units": config["units"],
        "ingested_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
        "filename": filename,
        "file_size_bytes": len(raw_bytes),
        "sha256": hashlib.sha256(
            raw_bytes
        ).hexdigest(),
        "response_time_seconds": 0.1,
        **metrics,
    }

    path.write_bytes(raw_bytes)

    path.with_suffix(
        ".metadata.json"
    ).write_text(
        json.dumps(
            metadata,
            indent=4,
        ),
        encoding="utf-8",
    )

    return path


def modify_metadata(
    path,
    field,
    value,
):

    metadata_path = path.with_suffix(
        ".metadata.json"
    )

    metadata = json.loads(
        metadata_path.read_text(
            encoding="utf-8"
        )
    )

    metadata[field] = value

    metadata_path.write_text(
        json.dumps(metadata),
        encoding="utf-8",
    )


def validate_day(
    path,
    config,
    settlement_date=date(2025, 1, 1),
):

    return incremental.validate_completed_window(
        paths=[path],
        start_date=settlement_date,
        end_date=settlement_date,
        config=config,
    )


# ============================================================
# 2. ELIGIBILITY DATE TESTS
# ============================================================

@pytest.mark.parametrize(
    "as_of, lag, expected",
    [
        (
            date(2026, 12, 30),
            1,
            date(2026, 12, 29),
        ),
        (
            date(2027, 1, 1),
            1,
            date(2026, 12, 31),
        ),
        (
            date(2026, 3, 1),
            1,
            date(2026, 2, 28),
        ),
        (
            date(2028, 3, 1),
            1,
            date(2028, 2, 29),
        ),
        (
            date(2027, 1, 3),
            7,
            date(2026, 12, 27),
        ),
    ],
)
def test_calculate_eligible_date(
    as_of,
    lag,
    expected,
):

    assert incremental.calculate_eligible_date(
        as_of,
        lag,
    ) == expected


@pytest.mark.parametrize(
    "lag",
    [0, -1, -7],
)
def test_invalid_availability_lag(lag):

    with pytest.raises(
        ValueError,
        match="Availability lag",
    ):

        incremental.calculate_eligible_date(
            date(2026, 12, 30),
            lag,
        )


# ============================================================
# 3. WINDOW CALCULATION TESTS
# ============================================================

def test_standard_incremental_windows():

    windows = (
        incremental.calculate_incremental_windows(
            watermark=date(2026, 12, 29),
            eligible_date=date(2027, 1, 2),
            overlap_days=7,
            historical_start=date(2025, 1, 1),
        )
    )

    assert windows["new"] == (
        date(2026, 12, 30),
        date(2027, 1, 2),
    )

    assert windows["refresh"] == (
        date(2026, 12, 23),
        date(2026, 12, 29),
    )


@pytest.mark.parametrize(
    "eligible_date",
    [
        date(2026, 12, 29),
        date(2026, 12, 28),
    ],
)
def test_no_new_eligible_dates(
    eligible_date,
):

    windows = (
        incremental.calculate_incremental_windows(
            watermark=date(2026, 12, 29),
            eligible_date=eligible_date,
            overlap_days=7,
            historical_start=date(2025, 1, 1),
        )
    )

    assert windows == {
        "new": None,
        "refresh": None,
    }


def test_zero_overlap():

    windows = (
        incremental.calculate_incremental_windows(
            watermark=date(2026, 12, 29),
            eligible_date=date(2026, 12, 30),
            overlap_days=0,
            historical_start=date(2025, 1, 1),
        )
    )

    assert windows["refresh"] is None

    assert windows["new"] == (
        date(2026, 12, 30),
        date(2026, 12, 30),
    )


def test_one_day_overlap():

    windows = (
        incremental.calculate_incremental_windows(
            watermark=date(2026, 12, 29),
            eligible_date=date(2026, 12, 30),
            overlap_days=1,
            historical_start=date(2025, 1, 1),
        )
    )

    assert windows["refresh"] == (
        date(2026, 12, 29),
        date(2026, 12, 29),
    )


def test_overlap_clamped_to_historical_start():

    windows = (
        incremental.calculate_incremental_windows(
            watermark=date(2025, 1, 3),
            eligible_date=date(2025, 1, 4),
            overlap_days=7,
            historical_start=date(2025, 1, 1),
        )
    )

    assert windows["refresh"] == (
        date(2025, 1, 1),
        date(2025, 1, 3),
    )


def test_negative_overlap_rejected():

    with pytest.raises(
        ValueError,
        match="Overlap days",
    ):

        incremental.calculate_incremental_windows(
            watermark=date(2026, 12, 29),
            eligible_date=date(2026, 12, 30),
            overlap_days=-1,
            historical_start=date(2025, 1, 1),
        )


def test_watermark_before_historical_start():

    with pytest.raises(
        ValueError,
        match="Watermark cannot precede",
    ):

        incremental.calculate_incremental_windows(
            watermark=date(2024, 12, 31),
            eligible_date=date(2025, 1, 2),
            overlap_days=7,
            historical_start=date(2025, 1, 1),
        )


# ============================================================
# 4. COMPLETED WINDOW MANIFEST TESTS
# ============================================================

def test_valid_single_batch(config):

    day = date(2025, 1, 1)

    path = write_batch(
        config,
        day,
        day,
    )

    summary = validate_day(
        path,
        config,
    )

    assert summary["batch_count"] == 1

    assert summary["row_count"] == 96

    assert summary["expected_records"] == 96

    assert summary["expected_settlement_periods"] == 48

    assert summary["active_settlement_periods"] == 48

    assert summary["record_completeness_pct"] == 100.0

    assert summary["active_price_coverage_pct"] == 100.0


def test_valid_multiple_batches(config):

    config["batch_days"] = 1

    first = write_batch(
        config,
        date(2025, 1, 1),
        date(2025, 1, 1),
    )

    second = write_batch(
        config,
        date(2025, 1, 2),
        date(2025, 1, 2),
    )

    summary = incremental.validate_completed_window(
        paths=[first, second],
        start_date=date(2025, 1, 1),
        end_date=date(2025, 1, 2),
        config=config,
    )

    assert summary["batch_count"] == 2

    assert summary["row_count"] == 192

    assert summary["active_settlement_periods"] == 96


def test_missing_completed_batch(config):

    with pytest.raises(
        ValueError,
        match="Unexpected number",
    ):

        incremental.validate_completed_window(
            paths=[],
            start_date=date(2025, 1, 1),
            end_date=date(2025, 1, 1),
            config=config,
        )


def test_duplicate_batch_filenames(config):

    config["batch_days"] = 1

    path = write_batch(
        config,
        date(2025, 1, 1),
        date(2025, 1, 1),
    )

    with pytest.raises(
        ValueError,
        match="Duplicate completed batch",
    ):

        incremental.validate_completed_window(
            paths=[path, path],
            start_date=date(2025, 1, 1),
            end_date=date(2025, 1, 2),
            config=config,
        )


def test_unexpected_batch_filename(config):

    path = write_batch(
        config,
        date(2025, 1, 2),
        date(2025, 1, 2),
    )

    with pytest.raises(
        ValueError,
        match="manifest",
    ):

        validate_day(
            path,
            config,
        )


def test_unexpected_batch_directory(
    config,
    tmp_path,
):

    path = (
        tmp_path
        / "unexpected"
        / "mid_20250101_20250101.json"
    )

    with pytest.raises(
        ValueError,
        match="Unexpected batch directory",
    ):

        validate_day(
            path,
            config,
        )


def test_missing_raw_file(config):

    day = date(2025, 1, 1)

    path = write_batch(
        config,
        day,
        day,
    )

    path.unlink()

    with pytest.raises(
        FileNotFoundError,
        match="Missing price batch",
    ):

        validate_day(
            path,
            config,
        )


def test_missing_metadata_file(config):

    day = date(2025, 1, 1)

    path = write_batch(
        config,
        day,
        day,
    )

    path.with_suffix(
        ".metadata.json"
    ).unlink()

    with pytest.raises(
        FileNotFoundError,
        match="Missing batch metadata",
    ):

        validate_day(
            path,
            config,
        )


# ============================================================
# 5. FILE INTEGRITY TESTS
# ============================================================

def test_checksum_mismatch(config):

    day = date(2025, 1, 1)

    path = write_batch(
        config,
        day,
        day,
    )

    path.write_bytes(
        path.read_bytes() + b" "
    )

    with pytest.raises(
        ValueError,
        match="Checksum mismatch",
    ):

        validate_day(
            path,
            config,
        )


def test_file_size_mismatch(config):

    day = date(2025, 1, 1)

    path = write_batch(
        config,
        day,
        day,
    )

    modify_metadata(
        path,
        "file_size_bytes",
        1,
    )

    with pytest.raises(
        ValueError,
        match="File size mismatch",
    ):

        validate_day(
            path,
            config,
        )


@pytest.mark.parametrize(
    "field, value",
    [
        ("missing_provider_records", 999),
        ("active_settlement_periods", 999),
        ("negative_prices", 999),
        ("zero_volumes", 999),
        ("record_completeness_pct", 10.0),
        ("schema_validation", "failed"),
        ("timestamp_validation", "failed"),
        ("numeric_validation", "failed"),
    ],
)
def test_metadata_metric_mismatch(
    config,
    field,
    value,
):

    day = date(2025, 1, 1)

    path = write_batch(
        config,
        day,
        day,
    )

    modify_metadata(
        path,
        field,
        value,
    )

    with pytest.raises(
        ValueError,
        match="metadata metric mismatch",
    ):

        validate_day(
            path,
            config,
        )


@pytest.mark.parametrize(
    "field, value",
    [
        ("source", "Unknown source"),
        ("provider", "Unknown provider"),
        ("dataset", "INVALID"),
        ("settlement_start_date", "2024-01-01"),
        ("settlement_end_date", "2024-01-01"),
        ("settlement_timezone", "UTC"),
        ("storage_timezone", "Europe/London"),
        ("data_providers", ["UNKNOWN"]),
        ("units", {"price": "USD/MWh"}),
    ],
)
def test_invalid_metadata_fields(
    config,
    field,
    value,
):

    day = date(2025, 1, 1)

    path = write_batch(
        config,
        day,
        day,
    )

    modify_metadata(
        path,
        field,
        value,
    )

    with pytest.raises(
        ValueError,
        match="invalid metadata field",
    ):

        validate_day(
            path,
            config,
        )


@pytest.mark.parametrize(
    "timestamp",
    [
        "2026-12-30T12:00:00",
        "2026-12-30T12:00:00+01:00",
        "2026-12-30T12:00:00-05:00",
    ],
)
def test_invalid_ingestion_timezone(
    config,
    timestamp,
):

    day = date(2025, 1, 1)

    path = write_batch(
        config,
        day,
        day,
    )

    modify_metadata(
        path,
        "ingested_at_utc",
        timestamp,
    )

    with pytest.raises(
        ValueError,
        match="invalid UTC ingestion timestamp",
    ):

        validate_day(
            path,
            config,
        )


# ============================================================
# 6. PRICE DATA QUALITY TESTS
# ============================================================

def test_missing_individual_provider_allowed(
    config,
    caplog,
):

    day = date(2025, 1, 1)

    payload = make_payload(
        config,
        day,
        day,
    )

    payload = [
        row
        for row in payload
        if not (
            row["dataProvider"] == "N2EXMIDP"
            and row["settlementPeriod"] == 1
        )
    ]

    path = write_batch(
        config,
        day,
        day,
        payload,
    )

    summary = validate_day(
        path,
        config,
    )

    assert summary["missing_provider_records"] == 1

    assert summary["active_price_coverage_pct"] == 100.0

    assert "missing provider records" in caplog.text


def test_missing_entire_period_rejected(config):

    day = date(2025, 1, 1)

    payload = make_payload(
        config,
        day,
        day,
    )

    payload = [
        row
        for row in payload
        if row["settlementPeriod"] != 1
    ]

    path = write_batch(
        config,
        day,
        day,
        payload,
    )

    with pytest.raises(
        ValueError,
        match="entirely missing settlement periods",
    ):

        validate_day(
            path,
            config,
        )


def test_empty_response_rejected(config):

    day = date(2025, 1, 1)

    path = write_batch(
        config,
        day,
        day,
        [],
    )

    with pytest.raises(
        ValueError,
        match="empty API response",
    ):

        validate_day(
            path,
            config,
        )


def test_zero_volume_period_allowed(
    config,
    caplog,
):

    day = date(2025, 1, 1)

    payload = make_payload(
        config,
        day,
        day,
    )

    for row in payload:

        if row["settlementPeriod"] == 1:

            row["price"] = 0.0

            row["volume"] = 0.0

    path = write_batch(
        config,
        day,
        day,
        payload,
    )

    summary = validate_day(
        path,
        config,
    )

    assert summary["periods_without_active_price"] == 1

    assert summary["observed_settlement_periods"] == 48

    assert summary["active_settlement_periods"] == 47

    assert "periods without active prices" in caplog.text


def test_negative_price_allowed(config):

    day = date(2025, 1, 1)

    payload = make_payload(
        config,
        day,
        day,
    )

    payload[0]["price"] = -25.0

    path = write_batch(
        config,
        day,
        day,
        payload,
    )

    summary = validate_day(
        path,
        config,
    )

    assert summary["negative_prices"] == 1

    assert summary["active_price_coverage_pct"] == 100.0


def test_zero_price_positive_volume_allowed(config):

    day = date(2025, 1, 1)

    payload = make_payload(
        config,
        day,
        day,
    )

    payload[0]["price"] = 0.0

    path = write_batch(
        config,
        day,
        day,
        payload,
    )

    summary = validate_day(
        path,
        config,
    )

    assert summary["active_price_coverage_pct"] == 100.0


def test_nonzero_price_zero_volume_warning(
    config,
    caplog,
):

    day = date(2025, 1, 1)

    payload = make_payload(
        config,
        day,
        day,
    )

    payload[1]["price"] = 25.0

    path = write_batch(
        config,
        day,
        day,
        payload,
    )

    summary = validate_day(
        path,
        config,
    )

    assert summary["row_count"] == 96

    assert "non-zero prices with zero volume" in caplog.text


def test_secondary_provider_supplies_active_price(config):

    day = date(2025, 1, 1)

    payload = make_payload(
        config,
        day,
        day,
    )

    payload[0]["price"] = 0.0

    payload[0]["volume"] = 0.0

    payload[1]["price"] = 70.0

    payload[1]["volume"] = 50.0

    path = write_batch(
        config,
        day,
        day,
        payload,
    )

    summary = validate_day(
        path,
        config,
    )

    assert summary["active_price_coverage_pct"] == 100.0


def test_exact_duplicate_rejected(config):

    day = date(2025, 1, 1)

    payload = make_payload(
        config,
        day,
        day,
    )

    payload.append(
        deepcopy(payload[0])
    )

    path = write_batch(
        config,
        day,
        day,
        payload,
    )

    with pytest.raises(
        ValueError,
        match="repeated business keys",
    ):

        validate_day(
            path,
            config,
        )


def test_conflicting_business_key_rejected(config):

    day = date(2025, 1, 1)

    payload = make_payload(
        config,
        day,
        day,
    )

    conflicting = deepcopy(
        payload[0]
    )

    conflicting["price"] = 150.0

    payload.append(conflicting)

    path = write_batch(
        config,
        day,
        day,
        payload,
    )

    with pytest.raises(
        ValueError,
        match="conflicting business keys",
    ):

        validate_day(
            path,
            config,
        )


# ============================================================
# 7. DAYLIGHT SAVING TIME TESTS
# ============================================================

@pytest.mark.parametrize(
    "day, expected_periods",
    [
        (date(2025, 3, 30), 46),
        (date(2025, 10, 26), 50),
        (date(2026, 3, 29), 46),
        (date(2026, 10, 25), 50),
    ],
)
def test_dst_window_validation(
    config,
    day,
    expected_periods,
):

    path = write_batch(
        config,
        day,
        day,
    )

    summary = validate_day(
        path,
        config,
        settlement_date=day,
    )

    assert (
        summary["expected_settlement_periods"]
        == expected_periods
    )

    assert (
        summary["row_count"]
        == expected_periods * 2
    )

    assert summary["active_price_coverage_pct"] == 100.0


# ============================================================
# 8. WINDOW EXECUTION TESTS
# ============================================================

@pytest.mark.parametrize(
    "force",
    [False, True],
)
def test_execute_window(
    monkeypatch,
    config,
    force,
):

    day = date(2025, 1, 1)

    path = write_batch(
        config,
        day,
        day,
    )

    ingestion = Mock(
        return_value=[path]
    )

    monkeypatch.setattr(
        incremental,
        "ingest_prices",
        ingestion,
    )

    summary = incremental.execute_window(
        window=(day, day),
        config=config,
        force=force,
    )

    ingestion.assert_called_once_with(
        start_date="2025-01-01",
        end_date="2025-01-01",
        force=force,
    )

    assert summary["row_count"] == 96


def test_execute_window_ingestion_failure(
    monkeypatch,
    config,
):

    ingestion = Mock(
        side_effect=RuntimeError(
            "Simulated API failure"
        )
    )

    monkeypatch.setattr(
        incremental,
        "ingest_prices",
        ingestion,
    )

    with pytest.raises(
        RuntimeError,
        match="Simulated API failure",
    ):

        incremental.execute_window(
            window=(
                date(2025, 1, 1),
                date(2025, 1, 1),
            ),
            config=config,
        )


# ============================================================
# 9. INCREMENTAL CONTROLLER TESTS
# ============================================================

def test_controller_no_op(
    monkeypatch,
    controller_config,
):

    execute = Mock()

    monkeypatch.setattr(
        incremental,
        "execute_window",
        execute,
    )

    result = incremental.ingest_prices_incremental(
        as_of_date=date(2026, 12, 30),
    )

    assert result["status"] == "no_op"

    assert result["watermark_updated"] is False

    assert result["new_window"] is None

    execute.assert_not_called()

    assert not Path(
        controller_config["incremental"]["state_file"]
    ).exists()


def test_controller_dry_run(
    monkeypatch,
    controller_config,
):

    execute = Mock()

    monkeypatch.setattr(
        incremental,
        "execute_window",
        execute,
    )

    result = incremental.ingest_prices_incremental(
        as_of_date=date(2027, 1, 3),
        dry_run=True,
    )

    assert result["status"] == "dry_run"

    assert result["new_window"] == [
        "2026-12-30",
        "2027-01-02",
    ]

    assert result["refresh_window"] == [
        "2026-12-23",
        "2026-12-29",
    ]

    assert result["new_watermark"] == "2026-12-29"

    assert result["watermark_updated"] is False

    execute.assert_not_called()

    assert not Path(
        controller_config["incremental"]["state_file"]
    ).exists()


def test_controller_successful_execution(
    monkeypatch,
    controller_config,
):

    new_summary = {
        "row_count": 384,
    }

    refresh_summary = {
        "row_count": 672,
    }

    execute = Mock(
        side_effect=[
            new_summary,
            refresh_summary,
        ]
    )

    monkeypatch.setattr(
        incremental,
        "execute_window",
        execute,
    )

    result = incremental.ingest_prices_incremental(
        as_of_date=date(2027, 1, 3),
    )

    assert result["status"] == "completed"

    assert result["watermark_updated"] is True

    assert result["new_watermark"] == "2027-01-02"

    assert result["new_summary"] == new_summary

    assert result["refresh_summary"] == refresh_summary

    assert execute.call_count == 2

    first_call = execute.call_args_list[0].kwargs

    second_call = execute.call_args_list[1].kwargs

    assert first_call["force"] is False

    assert second_call["force"] is True

    assert first_call["window"] == (
        date(2026, 12, 30),
        date(2027, 1, 2),
    )

    assert second_call["window"] == (
        date(2026, 12, 23),
        date(2026, 12, 29),
    )

    state_path = Path(
        controller_config["incremental"]["state_file"]
    )

    state = json.loads(
        state_path.read_text(
            encoding="utf-8"
        )
    )

    assert datetime.fromisoformat(
        state["watermark"]
    ) == datetime(
        2027,
        1,
        2,
        tzinfo=timezone.utc,
    )


def test_controller_repeat_run_is_no_op(
    monkeypatch,
    controller_config,
):

    execute = Mock(
        return_value={
            "row_count": 96,
        }
    )

    monkeypatch.setattr(
        incremental,
        "execute_window",
        execute,
    )

    first = incremental.ingest_prices_incremental(
        as_of_date=date(2027, 1, 3),
    )

    assert first["status"] == "completed"

    execute.reset_mock()

    second = incremental.ingest_prices_incremental(
        as_of_date=date(2027, 1, 3),
    )

    assert second["status"] == "no_op"

    assert second["previous_watermark"] == "2027-01-02"

    assert second["watermark_updated"] is False

    execute.assert_not_called()


def test_controller_zero_overlap(
    monkeypatch,
    controller_config,
):

    controller_config["incremental"]["overlap_days"] = 0

    execute = Mock(
        return_value={
            "row_count": 96,
        }
    )

    monkeypatch.setattr(
        incremental,
        "execute_window",
        execute,
    )

    result = incremental.ingest_prices_incremental(
        as_of_date=date(2026, 12, 31),
    )

    assert result["status"] == "completed"

    assert result["refresh_window"] is None

    assert result["refresh_summary"] is None

    assert execute.call_count == 1


@pytest.mark.parametrize(
    "failure_stage",
    ["new", "refresh"],
)
def test_failed_execution_preserves_watermark(
    monkeypatch,
    controller_config,
    failure_stage,
):

    state_path = Path(
        controller_config["incremental"]["state_file"]
    )

    original_watermark = datetime(
        2026,
        12,
        29,
        tzinfo=timezone.utc,
    )

    incremental.save_watermark(
        state_path,
        original_watermark,
    )

    original_state = state_path.read_bytes()

    error = RuntimeError(
        "Simulated ingestion failure"
    )

    if failure_stage == "new":

        execute = Mock(
            side_effect=error
        )

    else:

        execute = Mock(
            side_effect=[
                {"row_count": 96},
                error,
            ]
        )

    monkeypatch.setattr(
        incremental,
        "execute_window",
        execute,
    )

    with pytest.raises(
        RuntimeError,
        match="Simulated ingestion failure",
    ):

        incremental.ingest_prices_incremental(
            as_of_date=date(2027, 1, 3),
        )

    assert state_path.read_bytes() == original_state

    assert execute.call_count == (
        1 if failure_stage == "new" else 2
    )


def test_initial_failure_creates_no_watermark(
    monkeypatch,
    controller_config,
):

    execute = Mock(
        side_effect=RuntimeError(
            "Simulated failure"
        )
    )

    monkeypatch.setattr(
        incremental,
        "execute_window",
        execute,
    )

    with pytest.raises(
        RuntimeError,
        match="Simulated failure",
    ):

        incremental.ingest_prices_incremental(
            as_of_date=date(2027, 1, 3),
        )

    assert not Path(
        controller_config["incremental"]["state_file"]
    ).exists()


def test_non_midnight_watermark_rejected(
    monkeypatch,
    controller_config,
):

    state_path = Path(
        controller_config["incremental"]["state_file"]
    )

    incremental.save_watermark(
        state_path,
        datetime(
            2026,
            12,
            29,
            12,
            tzinfo=timezone.utc,
        ),
    )

    execute = Mock()

    monkeypatch.setattr(
        incremental,
        "execute_window",
        execute,
    )

    with pytest.raises(
        ValueError,
        match="UTC midnight",
    ):

        incremental.ingest_prices_incremental(
            as_of_date=date(2027, 1, 3),
        )

    execute.assert_not_called()


def test_watermark_saved_after_both_windows(
    monkeypatch,
    controller_config,
):

    events = []

    def execute(
        window,
        config,
        force=False,
    ):

        events.append(
            "refresh" if force else "new"
        )

        return {
            "row_count": 96,
        }

    def save(
        state_path,
        watermark,
    ):

        events.append("save")

    monkeypatch.setattr(
        incremental,
        "execute_window",
        execute,
    )

    monkeypatch.setattr(
        incremental,
        "save_watermark",
        save,
    )

    result = incremental.ingest_prices_incremental(
        as_of_date=date(2027, 1, 3),
    )

    assert events == [
        "new",
        "refresh",
        "save",
    ]

    assert result["watermark_updated"] is True


def test_watermark_save_failure_propagates(
    monkeypatch,
    controller_config,
):

    execute = Mock(
        return_value={
            "row_count": 96,
        }
    )

    save = Mock(
        side_effect=OSError(
            "Simulated state write failure"
        )
    )

    monkeypatch.setattr(
        incremental,
        "execute_window",
        execute,
    )

    monkeypatch.setattr(
        incremental,
        "save_watermark",
        save,
    )

    with pytest.raises(
        OSError,
        match="Simulated state write failure",
    ):

        incremental.ingest_prices_incremental(
            as_of_date=date(2027, 1, 3),
        )

    assert execute.call_count == 2

    save.assert_called_once()

    assert not Path(
        controller_config["incremental"]["state_file"]
    ).exists()