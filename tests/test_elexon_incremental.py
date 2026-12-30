from datetime import datetime, timezone
from unittest.mock import Mock

import pytest

from greengrid.ingestion import elexon_incremental
from greengrid.utils.watermark import (
    load_watermark,
    save_watermark
)


INITIAL_WATERMARK = "2026-12-30T00:00:00Z"

WATERMARK = datetime(
    2026, 12, 30, tzinfo=timezone.utc
)

CURRENT_TIME = datetime(
    2026, 12, 30, 15, 0,
    tzinfo=timezone.utc
)


@pytest.fixture
def incremental_config(tmp_path, monkeypatch):

    config = {
        "sources": {
            "elexon": {
                "incremental": {
                    "state_file": "state/watermark.json",
                    "initial_watermark": INITIAL_WATERMARK,
                    "overlap_hours": 24,
                    "safety_lag_minutes": 15
                }
            }
        }
    }

    monkeypatch.setattr(
        elexon_incremental,
        "ROOT_DIR",
        tmp_path
    )

    monkeypatch.setattr(
        elexon_incremental,
        "load_config",
        lambda: config
    )

    return tmp_path / "state" / "watermark.json"


@pytest.fixture
def mock_ingestion(tmp_path, monkeypatch):

    batch_path = tmp_path / "batch.json"

    mocked = Mock(return_value=[batch_path])

    monkeypatch.setattr(
        elexon_incremental,
        "ingest_elexon",
        mocked
    )

    return mocked


def test_calculate_extraction_window():

    result = (
        elexon_incremental.calculate_extraction_window(
            watermark=WATERMARK,
            current_time=CURRENT_TIME,
            overlap_hours=24,
            safety_lag_minutes=15
        )
    )

    assert result is not None

    start, end = result

    assert start == datetime(
        2026, 12, 29,
        tzinfo=timezone.utc
    )

    assert end == datetime(
        2026, 12, 30, 14, 45,
        tzinfo=timezone.utc
    )


def test_zero_overlap():

    result = (
        elexon_incremental.calculate_extraction_window(
            WATERMARK,
            CURRENT_TIME,
            0,
            15
        )
    )

    assert result is not None

    start, _ = result

    assert start == WATERMARK


def test_zero_safety_lag():

    result = (
        elexon_incremental.calculate_extraction_window(
            WATERMARK,
            CURRENT_TIME,
            24,
            0
        )
    )

    assert result is not None

    _, end = result

    assert end == CURRENT_TIME


def test_negative_overlap():

    with pytest.raises(ValueError):

        elexon_incremental.calculate_extraction_window(
            WATERMARK,
            CURRENT_TIME,
            -1,
            15
        )


def test_negative_safety_lag():

    with pytest.raises(ValueError):

        elexon_incremental.calculate_extraction_window(
            WATERMARK,
            CURRENT_TIME,
            24,
            -1
        )


def test_naive_watermark():

    with pytest.raises(ValueError):

        elexon_incremental.calculate_extraction_window(
            datetime(2026, 12, 30),
            CURRENT_TIME,
            24,
            15
        )


def test_naive_current_time():

    with pytest.raises(ValueError):

        elexon_incremental.calculate_extraction_window(
            WATERMARK,
            datetime(2026, 12, 30, 15),
            24,
            15
        )


def test_no_new_extraction_window():

    result = (
        elexon_incremental.calculate_extraction_window(
            WATERMARK,
            WATERMARK,
            24,
            15
        )
    )

    assert result is None


def test_timestamp_precision():

    current_time = CURRENT_TIME.replace(
        microsecond=123456
    )

    result = (
        elexon_incremental.calculate_extraction_window(
            WATERMARK,
            current_time,
            24,
            15
        )
    )

    assert result is not None

    _, end = result

    assert end.microsecond == 0


def test_first_incremental_execution(
    incremental_config,
    mock_ingestion
):

    files = elexon_incremental.ingest_incremental(
        current_time=CURRENT_TIME
    )

    assert len(files) == 1

    mock_ingestion.assert_called_once_with(
        start_date="2026-12-29T00:00:00+00:00",
        end_date="2026-12-30T14:45:00+00:00",
        force=True
    )

    assert load_watermark(
        incremental_config,
        INITIAL_WATERMARK
    ) == datetime(
        2026, 12, 30, 14, 45,
        tzinfo=timezone.utc
    )


def test_resume_from_saved_watermark(
    incremental_config,
    mock_ingestion
):

    previous = datetime(
        2026, 12, 30, 12,
        tzinfo=timezone.utc
    )

    save_watermark(
        incremental_config,
        previous
    )

    elexon_incremental.ingest_incremental(
        current_time=CURRENT_TIME
    )

    mock_ingestion.assert_called_once_with(
        start_date="2026-12-29T12:00:00+00:00",
        end_date="2026-12-30T14:45:00+00:00",
        force=True
    )


def test_failed_ingestion_preserves_watermark(
    incremental_config,
    mock_ingestion
):

    save_watermark(
        incremental_config,
        WATERMARK
    )

    mock_ingestion.side_effect = RuntimeError(
        "Simulated ingestion failure"
    )

    with pytest.raises(RuntimeError):

        elexon_incremental.ingest_incremental(
            current_time=CURRENT_TIME
        )

    assert load_watermark(
        incremental_config,
        INITIAL_WATERMARK
    ) == WATERMARK


def test_failed_first_execution(
    incremental_config,
    mock_ingestion
):

    mock_ingestion.side_effect = RuntimeError(
        "Simulated first-run failure"
    )

    with pytest.raises(RuntimeError):

        elexon_incremental.ingest_incremental(
            current_time=CURRENT_TIME
        )

    assert not incremental_config.exists()


def test_empty_batch_list_preserves_watermark(
    incremental_config,
    mock_ingestion
):

    save_watermark(
        incremental_config,
        WATERMARK
    )

    mock_ingestion.return_value = []

    with pytest.raises(
        RuntimeError,
        match="no batch files"
    ):

        elexon_incremental.ingest_incremental(
            current_time=CURRENT_TIME
        )

    assert load_watermark(
        incremental_config,
        INITIAL_WATERMARK
    ) == WATERMARK


def test_no_new_data_skips_ingestion(
    incremental_config,
    mock_ingestion
):

    save_watermark(
        incremental_config,
        WATERMARK
    )

    original_state = incremental_config.read_bytes()

    result = elexon_incremental.ingest_incremental(
        current_time=WATERMARK
    )

    assert result == []

    mock_ingestion.assert_not_called()

    assert (
        incremental_config.read_bytes()
        == original_state
    )