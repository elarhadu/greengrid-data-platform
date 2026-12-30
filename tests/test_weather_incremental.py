import json

from datetime import date, datetime, timezone
from unittest.mock import Mock

import pandas as pd
import pytest

from greengrid.ingestion import weather_incremental as wi


# 1. Test fixtures.

@pytest.fixture
def weather_config():
    return {
        "historical": {
            "start_date": "2025-01-01",
            "end_date": "2025-12-31",
        },
        "incremental": {
            "state_file": "data/state/weather_watermark.json",
            "initial_watermark": "2025-12-31T00:00:00Z",
            "availability_lag_days": 7,
            "overlap_days": 7,
        },
        "sampling": {
            "clusters": {
                "Solar Photovoltaics": 1,
                "Wind Onshore": 1,
                "Wind Offshore": 1,
            }
        },
    }


@pytest.fixture
def controller(tmp_path, monkeypatch, weather_config):

    monkeypatch.setattr(wi, "ROOT_DIR", tmp_path)

    monkeypatch.setattr(
        wi,
        "load_config",
        lambda: {
            "sources": {
                "weather": weather_config
            }
        },
    )

    locations = pd.DataFrame({
        "cluster_id": [
            "SOL-001",
            "WON-001",
            "WOF-001",
        ]
    })

    monkeypatch.setattr(
        wi,
        "load_weather_locations",
        lambda config: locations,
    )

    execute = Mock(return_value=[])

    monkeypatch.setattr(
        wi,
        "execute_window",
        execute,
    )

    state_path = (
        tmp_path
        / "data/state/weather_watermark.json"
    )

    return execute, state_path


@pytest.fixture
def valid_batch(tmp_path):

    path = tmp_path / "weather_test.json"

    path.write_text(
        "{}",
        encoding="utf-8",
    )

    metadata = {
        "cluster_id": "SOL-001",
        "request_parameters": {
            "start_date": "2026-01-01",
            "end_date": "2026-01-02",
        },
        "row_count": 48,
        "schema_validation": "passed",
        "unit_validation": "passed",
        "timestamp_validation": "passed",
        "total_missing_values": 0,
        "range_violations": {
            "temperature_2m": 0,
        },
    }

    metadata_path = path.with_suffix(
        ".metadata.json"
    )

    metadata_path.write_text(
        json.dumps(metadata),
        encoding="utf-8",
    )

    return path, metadata_path, metadata


# 2. Availability date tests.

def test_calculate_eligible_date():

    result = wi.calculate_eligible_date(
        date(2026, 1, 15),
        7,
    )

    assert result == date(2026, 1, 8)


def test_eligible_date_crosses_year():

    result = wi.calculate_eligible_date(
        date(2026, 1, 3),
        7,
    )

    assert result == date(2025, 12, 27)


def test_eligible_date_leap_year():

    result = wi.calculate_eligible_date(
        date(2028, 3, 1),
        1,
    )

    assert result == date(2028, 2, 29)


@pytest.mark.parametrize("lag", [0, -1, -7])
def test_invalid_availability_lag(lag):

    with pytest.raises(ValueError):
        wi.calculate_eligible_date(
            date(2026, 1, 15),
            lag,
        )


# 3. Incremental window tests.

def test_incremental_windows():

    result = wi.calculate_incremental_windows(
        watermark=date(2025, 12, 31),
        eligible_date=date(2026, 1, 8),
        overlap_days=7,
        historical_start=date(2025, 1, 1),
    )

    assert result["new"] == (
        date(2026, 1, 1),
        date(2026, 1, 8),
    )

    assert result["refresh"] == (
        date(2025, 12, 25),
        date(2025, 12, 31),
    )


@pytest.mark.parametrize(
    "eligible_date",
    [
        date(2025, 12, 31),
        date(2025, 12, 30),
    ],
)
def test_no_new_eligible_data(eligible_date):

    result = wi.calculate_incremental_windows(
        watermark=date(2025, 12, 31),
        eligible_date=eligible_date,
        overlap_days=7,
        historical_start=date(2025, 1, 1),
    )

    assert result == {
        "new": None,
        "refresh": None,
    }


def test_zero_overlap():

    result = wi.calculate_incremental_windows(
        watermark=date(2025, 12, 31),
        eligible_date=date(2026, 1, 8),
        overlap_days=0,
        historical_start=date(2025, 1, 1),
    )

    assert result["new"] is not None
    assert result["refresh"] is None


def test_overlap_respects_historical_start():

    result = wi.calculate_incremental_windows(
        watermark=date(2025, 1, 3),
        eligible_date=date(2025, 1, 10),
        overlap_days=7,
        historical_start=date(2025, 1, 1),
    )

    assert result["refresh"] == (
        date(2025, 1, 1),
        date(2025, 1, 3),
    )


def test_negative_overlap():

    with pytest.raises(ValueError):
        wi.calculate_incremental_windows(
            watermark=date(2025, 12, 31),
            eligible_date=date(2026, 1, 8),
            overlap_days=-1,
            historical_start=date(2025, 1, 1),
        )


def test_watermark_before_historical_start():

    with pytest.raises(ValueError):
        wi.calculate_incremental_windows(
            watermark=date(2024, 12, 31),
            eligible_date=date(2026, 1, 8),
            overlap_days=7,
            historical_start=date(2025, 1, 1),
        )


# 4. Batch validation tests.

def validate_test_batch(paths):

    wi.validate_completed_window(
        paths=paths,
        cluster_ids=["SOL-001"],
        start_date=date(2026, 1, 1),
        end_date=date(2026, 1, 2),
    )


def test_valid_completed_window(valid_batch):

    path, _, _ = valid_batch

    validate_test_batch([path])


def test_missing_batch():

    with pytest.raises(ValueError):
        validate_test_batch([])


def test_missing_raw_file(valid_batch):

    path, _, _ = valid_batch

    path.unlink()

    with pytest.raises(FileNotFoundError):
        validate_test_batch([path])


def test_missing_metadata_file(valid_batch):

    path, metadata_path, _ = valid_batch

    metadata_path.unlink()

    with pytest.raises(FileNotFoundError):
        validate_test_batch([path])


@pytest.mark.parametrize(
    "field, value",
    [
        ("row_count", 47),
        ("schema_validation", "failed"),
        ("unit_validation", "failed"),
        ("timestamp_validation", "failed"),
        ("total_missing_values", 1),
        ("range_violations", {"temperature_2m": 1}),
        ("cluster_id", "SOL-999"),
    ],
)
def test_invalid_batch_metadata(
    valid_batch,
    field,
    value,
):

    path, metadata_path, metadata = valid_batch

    metadata[field] = value

    metadata_path.write_text(
        json.dumps(metadata),
        encoding="utf-8",
    )

    with pytest.raises(ValueError):
        validate_test_batch([path])


def test_duplicate_batch_paths(valid_batch):

    path, _, _ = valid_batch

    with pytest.raises(
        ValueError,
        match="Duplicate batch paths",
    ):

        wi.validate_completed_window(
            paths=[path, path],
            cluster_ids=[
                "SOL-001",
                "WON-001",
            ],
            start_date=date(2026, 1, 1),
            end_date=date(2026, 1, 2),
        )


# 5. Incremental controller tests.

def test_dry_run_does_not_execute(controller):

    execute, state_path = controller

    result = wi.ingest_weather_incremental(
        as_of_date=date(2026, 1, 15),
        dry_run=True,
    )

    assert result == []
    execute.assert_not_called()
    assert not state_path.exists()


def test_no_new_data_does_not_execute(controller):

    execute, state_path = controller

    result = wi.ingest_weather_incremental(
        as_of_date=date(2026, 1, 7),
    )

    assert result == []
    execute.assert_not_called()
    assert not state_path.exists()


def test_successful_checkpoint_advancement(controller):

    execute, state_path = controller

    wi.ingest_weather_incremental(
        as_of_date=date(2026, 1, 15),
    )

    assert execute.call_count == 2

    watermark = wi.load_watermark(
        state_path,
        "2025-12-31T00:00:00Z",
    )

    assert watermark == datetime(
        2026, 1, 8,
        tzinfo=timezone.utc,
    )


def test_new_and_refresh_execution_order(controller):

    execute, _ = controller

    wi.ingest_weather_incremental(
        as_of_date=date(2026, 1, 15),
    )

    new_call = execute.call_args_list[0].kwargs
    refresh_call = execute.call_args_list[1].kwargs

    assert new_call["start_date"] == date(
        2026, 1, 1
    )

    assert new_call["end_date"] == date(
        2026, 1, 8
    )

    assert new_call["force"] is False

    assert refresh_call["start_date"] == date(
        2025, 12, 25
    )

    assert refresh_call["end_date"] == date(
        2025, 12, 31
    )

    assert refresh_call["force"] is True


def test_new_window_failure_preserves_checkpoint(
    controller,
):

    execute, state_path = controller

    execute.side_effect = RuntimeError(
        "Ingestion failed"
    )

    with pytest.raises(RuntimeError):
        wi.ingest_weather_incremental(
            as_of_date=date(2026, 1, 15),
        )

    assert not state_path.exists()
    assert execute.call_count == 1


def test_refresh_failure_preserves_checkpoint(
    controller,
):

    execute, state_path = controller

    execute.side_effect = [
        [],
        RuntimeError("Refresh failed"),
    ]

    with pytest.raises(RuntimeError):
        wi.ingest_weather_incremental(
            as_of_date=date(2026, 1, 15),
        )

    assert not state_path.exists()
    assert execute.call_count == 2


def test_existing_checkpoint_preserved_on_failure(
    controller,
):

    execute, state_path = controller

    original = datetime(
        2026, 1, 8,
        tzinfo=timezone.utc,
    )

    wi.save_watermark(
        state_path,
        original,
    )

    execute.side_effect = RuntimeError(
        "Ingestion failed"
    )

    with pytest.raises(RuntimeError):
        wi.ingest_weather_incremental(
            as_of_date=date(2026, 1, 16),
        )

    assert wi.load_watermark(
        state_path,
        "2025-12-31T00:00:00Z",
    ) == original


def test_subsequent_incremental_execution(controller):

    execute, state_path = controller

    wi.ingest_weather_incremental(
        as_of_date=date(2026, 1, 15),
    )

    execute.reset_mock()

    wi.ingest_weather_incremental(
        as_of_date=date(2026, 1, 16),
    )

    new_call = execute.call_args_list[0].kwargs

    assert new_call["start_date"] == date(
        2026, 1, 9
    )

    assert new_call["end_date"] == date(
        2026, 1, 9
    )

    assert wi.load_watermark(
        state_path,
        "2025-12-31T00:00:00Z",
    ).date() == date(2026, 1, 9)


def test_repeated_execution_is_noop(controller):

    execute, _ = controller

    wi.ingest_weather_incremental(
        as_of_date=date(2026, 1, 15),
    )

    execute.reset_mock()

    result = wi.ingest_weather_incremental(
        as_of_date=date(2026, 1, 15),
    )

    assert result == []
    execute.assert_not_called()


def test_invalid_location_catalogue(
    controller,
    monkeypatch,
):

    execute, state_path = controller

    monkeypatch.setattr(
        wi,
        "load_weather_locations",
        lambda config: pd.DataFrame({
            "cluster_id": ["SOL-001"]
        }),
    )

    with pytest.raises(
        ValueError,
        match="Unexpected weather location catalogue",
    ):
        wi.ingest_weather_incremental(
            as_of_date=date(2026, 1, 15),
        )

    execute.assert_not_called()
    assert not state_path.exists()