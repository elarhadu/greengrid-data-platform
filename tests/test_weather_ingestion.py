import hashlib
import json

from datetime import date
from unittest.mock import Mock

import pandas as pd
import pytest
import requests

from greengrid.ingestion import weather

from greengrid.ingestion.weather import (
    generate_monthly_batches,
    load_weather_locations,
    build_request_parameters,
    request_fingerprint,
    validate_payload,
    calculate_grid_displacement,
    validate_cached_batch,
    ingest_weather_batch,
    ingest_weather
)


# --------------------------------------------------
# Fixtures
# --------------------------------------------------

@pytest.fixture
def weather_config():

    return {
        "name": "Historical Weather Data",
        "provider": "Open-Meteo",
        "url": "https://example.com/weather",
        "raw_directory": "data/raw/weather",
        "location_directory": "data/processed/weather",
        "timeout": 60,
        "timezone": "UTC",
        "model": "era5",
        "wind_speed_unit": "ms",
        "temperature_unit": "celsius",
        "precipitation_unit": "mm",
        "licence": "CC BY 4.0",
        "attribution": "Weather data by Open-Meteo.com",
        "batch_frequency": "monthly",
        "request_delay_seconds": 0,
        "cell_selection": {
            "Solar Photovoltaics": "land",
            "Wind Onshore": "land",
            "Wind Offshore": "sea"
        },
        "hourly_variables": [
            "temperature_2m",
            "precipitation",
            "cloud_cover",
            "wind_speed_10m",
            "wind_speed_100m",
            "wind_direction_100m",
            "shortwave_radiation",
            "direct_radiation",
            "diffuse_radiation"
        ],
        "expected_units": {
            "time": "iso8601",
            "temperature_2m": "°C",
            "precipitation": "mm",
            "cloud_cover": "%",
            "wind_speed_10m": "m/s",
            "wind_speed_100m": "m/s",
            "wind_direction_100m": "°",
            "shortwave_radiation": "W/m²",
            "direct_radiation": "W/m²",
            "diffuse_radiation": "W/m²"
        },
        "quality": {
            "grid_displacement_warning_km": 30,
            "allow_missing_values": True
        }
    }


@pytest.fixture
def location():

    return {
        "cluster_id": "SOL-001",
        "technology": "Solar Photovoltaics",
        "latitude": 51.5,
        "longitude": -1.75,
        "representative_project_id": 1001,
        "representative_site_name": "Test Solar Farm",
        "cluster_capacity_mw": 500.0,
        "technology_capacity_weight": 0.25
    }


@pytest.fixture
def start_date():

    return date(2025, 1, 1)


@pytest.fixture
def end_date():

    return date(2025, 1, 1)


@pytest.fixture
def valid_payload(weather_config):

    timestamps = pd.date_range(
        start="2025-01-01",
        periods=24,
        freq="h"
    )

    return {
        "latitude": 51.5,
        "longitude": -1.75,
        "utc_offset_seconds": 0,
        "timezone": "GMT",
        "elevation": 100.0,
        "hourly_units": (
            weather_config["expected_units"].copy()
        ),
        "hourly": {
            "time": timestamps.strftime(
                "%Y-%m-%dT%H:%M"
            ).tolist(),
            "temperature_2m": [5.0] * 24,
            "precipitation": [0.0] * 24,
            "cloud_cover": [50] * 24,
            "wind_speed_10m": [4.0] * 24,
            "wind_speed_100m": [8.0] * 24,
            "wind_direction_100m": [270] * 24,
            "shortwave_radiation": [100.0] * 24,
            "direct_radiation": [60.0] * 24,
            "diffuse_radiation": [40.0] * 24
        }
    }


@pytest.fixture
def mock_session(valid_payload):

    response = Mock()

    response.content = json.dumps(
        valid_payload
    ).encode("utf-8")

    response.raise_for_status.return_value = None

    session = Mock()

    session.get.return_value = response

    return session


@pytest.fixture
def catalogue_file(
    tmp_path,
    monkeypatch,
    weather_config,
    location
):

    monkeypatch.setattr(
        weather,
        "ROOT_DIR",
        tmp_path
    )

    directory = (
        tmp_path
        / weather_config["location_directory"]
    )

    directory.mkdir(
        parents=True,
        exist_ok=True
    )

    path = directory / "weather_locations.csv"

    pd.DataFrame([location]).to_csv(
        path,
        index=False
    )

    return path


@pytest.fixture
def saved_batch(
    tmp_path,
    monkeypatch,
    location,
    start_date,
    end_date,
    weather_config,
    mock_session
):

    monkeypatch.setattr(
        weather,
        "ROOT_DIR",
        tmp_path
    )

    return ingest_weather_batch(
        location,
        start_date,
        end_date,
        weather_config,
        mock_session
    )


# --------------------------------------------------
# 1. Monthly batch generation
# --------------------------------------------------

def test_full_year_batches():

    batches = list(
        generate_monthly_batches(
            "2025-01-01",
            "2025-12-31"
        )
    )

    assert len(batches) == 12

    assert batches[0] == (
        date(2025, 1, 1),
        date(2025, 1, 31)
    )

    assert batches[-1] == (
        date(2025, 12, 1),
        date(2025, 12, 31)
    )


def test_partial_month_batches():

    batches = list(
        generate_monthly_batches(
            "2025-01-15",
            "2025-03-10"
        )
    )

    assert batches == [
        (
            date(2025, 1, 15),
            date(2025, 1, 31)
        ),
        (
            date(2025, 2, 1),
            date(2025, 2, 28)
        ),
        (
            date(2025, 3, 1),
            date(2025, 3, 10)
        )
    ]


def test_leap_year_batch():

    batches = list(
        generate_monthly_batches(
            "2024-02-01",
            "2024-02-29"
        )
    )

    assert batches == [
        (
            date(2024, 2, 1),
            date(2024, 2, 29)
        )
    ]


def test_single_day_batch():

    batches = list(
        generate_monthly_batches(
            "2025-01-01",
            "2025-01-01"
        )
    )

    assert len(batches) == 1

    assert batches[0][0] == batches[0][1]


def test_invalid_date_range():

    with pytest.raises(
        ValueError,
        match="Start date must not be after"
    ):

        list(
            generate_monthly_batches(
                "2025-02-01",
                "2025-01-01"
            )
        )


def test_year_boundary():

    batches = list(
        generate_monthly_batches(
            "2024-12-15",
            "2025-01-15"
        )
    )

    assert batches == [
        (
            date(2024, 12, 15),
            date(2024, 12, 31)
        ),
        (
            date(2025, 1, 1),
            date(2025, 1, 15)
        )
    ]


# --------------------------------------------------
# 2. Location catalogue validation
# --------------------------------------------------

def test_load_weather_locations(
    catalogue_file,
    weather_config
):

    locations = load_weather_locations(
        weather_config
    )

    assert len(locations) == 1

    assert locations["cluster_id"].iloc[0] == "SOL-001"


def test_missing_catalogue(
    tmp_path,
    monkeypatch,
    weather_config
):

    monkeypatch.setattr(
        weather,
        "ROOT_DIR",
        tmp_path
    )

    with pytest.raises(FileNotFoundError):

        load_weather_locations(
            weather_config
        )


def test_missing_catalogue_columns(
    catalogue_file,
    weather_config
):

    pd.DataFrame({
        "cluster_id": ["SOL-001"]
    }).to_csv(
        catalogue_file,
        index=False
    )

    with pytest.raises(
        ValueError,
        match="Missing catalogue columns"
    ):

        load_weather_locations(
            weather_config
        )


def test_duplicate_cluster_ids(
    catalogue_file,
    weather_config,
    location
):

    pd.DataFrame([
        location,
        location
    ]).to_csv(
        catalogue_file,
        index=False
    )

    with pytest.raises(
        ValueError,
        match="Duplicate cluster IDs"
    ):

        load_weather_locations(
            weather_config
        )


def test_invalid_catalogue_coordinates(
    catalogue_file,
    weather_config,
    location
):

    location["latitude"] = 100.0

    pd.DataFrame([location]).to_csv(
        catalogue_file,
        index=False
    )

    with pytest.raises(
        ValueError,
        match="Invalid catalogue latitude"
    ):

        load_weather_locations(
            weather_config
        )


def test_unsupported_technology(
    catalogue_file,
    weather_config,
    location
):

    location["technology"] = "Unknown"

    pd.DataFrame([location]).to_csv(
        catalogue_file,
        index=False
    )

    with pytest.raises(
        ValueError,
        match="Unsupported technologies"
    ):

        load_weather_locations(
            weather_config
        )


# --------------------------------------------------
# 3. Request construction and fingerprinting
# --------------------------------------------------

def test_land_request_parameters(
    location,
    start_date,
    end_date,
    weather_config
):

    params = build_request_parameters(
        location,
        start_date,
        end_date,
        weather_config
    )

    assert params["models"] == "era5"

    assert params["timezone"] == "UTC"

    assert params["cell_selection"] == "land"

    assert params["wind_speed_unit"] == "ms"

    assert params["start_date"] == "2025-01-01"

    assert "elevation" not in params


def test_offshore_request_parameters(
    location,
    start_date,
    end_date,
    weather_config
):

    location["technology"] = "Wind Offshore"

    params = build_request_parameters(
        location,
        start_date,
        end_date,
        weather_config
    )

    assert params["cell_selection"] == "sea"

    assert params["elevation"] == "nan"


def test_fingerprint_deterministic():

    params = {
        "latitude": 51.5,
        "longitude": -1.75
    }

    first = request_fingerprint(
        "https://example.com",
        params
    )

    second = request_fingerprint(
        "https://example.com",
        params
    )

    assert first == second

    assert len(first) == 64


def test_fingerprint_parameter_order():

    first = request_fingerprint(
        "https://example.com",
        {
            "latitude": 51.5,
            "longitude": -1.75
        }
    )

    second = request_fingerprint(
        "https://example.com",
        {
            "longitude": -1.75,
            "latitude": 51.5
        }
    )

    assert first == second


def test_fingerprint_changes_with_model():

    first = request_fingerprint(
        "https://example.com",
        {"models": "era5"}
    )

    second = request_fingerprint(
        "https://example.com",
        {"models": "era5_land"}
    )

    assert first != second


def test_fingerprint_changes_with_url():

    first = request_fingerprint(
        "https://example.com/first",
        {"models": "era5"}
    )

    second = request_fingerprint(
        "https://example.com/second",
        {"models": "era5"}
    )

    assert first != second


# --------------------------------------------------
# 4. Weather payload validation
# --------------------------------------------------

def test_valid_payload(
    valid_payload,
    start_date,
    end_date,
    weather_config
):

    result = validate_payload(
        valid_payload,
        start_date,
        end_date,
        weather_config
    )

    assert result["row_count"] == 24

    assert result["variable_count"] == 9

    assert result["measurement_count"] == 216

    assert result["total_missing_values"] == 0

    assert result["schema_validation"] == "passed"


def test_invalid_payload_type(
    start_date,
    end_date,
    weather_config
):

    with pytest.raises(
        ValueError,
        match="must be a JSON object"
    ):

        validate_payload(
            [],
            start_date,
            end_date,
            weather_config
        )


def test_api_error_payload(
    start_date,
    end_date,
    weather_config
):

    with pytest.raises(
        ValueError,
        match="Invalid request"
    ):

        validate_payload(
            {
                "error": True,
                "reason": "Invalid request"
            },
            start_date,
            end_date,
            weather_config
        )


def test_missing_response_field(
    valid_payload,
    start_date,
    end_date,
    weather_config
):

    del valid_payload["hourly"]

    with pytest.raises(
        ValueError,
        match="Missing response fields"
    ):

        validate_payload(
            valid_payload,
            start_date,
            end_date,
            weather_config
        )


def test_missing_hourly_variable(
    valid_payload,
    start_date,
    end_date,
    weather_config
):

    del valid_payload["hourly"]["temperature_2m"]

    with pytest.raises(
        ValueError,
        match="Missing hourly field"
    ):

        validate_payload(
            valid_payload,
            start_date,
            end_date,
            weather_config
        )


def test_incorrect_array_length(
    valid_payload,
    start_date,
    end_date,
    weather_config
):

    valid_payload["hourly"]["temperature_2m"].pop()

    with pytest.raises(
        ValueError,
        match="Incorrect array length"
    ):

        validate_payload(
            valid_payload,
            start_date,
            end_date,
            weather_config
        )


def test_incorrect_measurement_unit(
    valid_payload,
    start_date,
    end_date,
    weather_config
):

    valid_payload["hourly_units"][
        "wind_speed_100m"
    ] = "km/h"

    with pytest.raises(
        ValueError,
        match="Unexpected unit"
    ):

        validate_payload(
            valid_payload,
            start_date,
            end_date,
            weather_config
        )


def test_non_utc_response(
    valid_payload,
    start_date,
    end_date,
    weather_config
):

    valid_payload["utc_offset_seconds"] = 3600

    with pytest.raises(
        ValueError,
        match="must use UTC"
    ):

        validate_payload(
            valid_payload,
            start_date,
            end_date,
            weather_config
        )


def test_duplicate_timestamps(
    valid_payload,
    start_date,
    end_date,
    weather_config
):

    valid_payload["hourly"]["time"][1] = (
        valid_payload["hourly"]["time"][0]
    )

    with pytest.raises(
        ValueError,
        match="Invalid or incomplete hourly timestamps"
    ):

        validate_payload(
            valid_payload,
            start_date,
            end_date,
            weather_config
        )


def test_unordered_timestamps(
    valid_payload,
    start_date,
    end_date,
    weather_config
):

    valid_payload["hourly"]["time"].reverse()

    with pytest.raises(
        ValueError,
        match="Invalid or incomplete hourly timestamps"
    ):

        validate_payload(
            valid_payload,
            start_date,
            end_date,
            weather_config
        )


def test_invalid_timestamp(
    valid_payload,
    start_date,
    end_date,
    weather_config
):

    valid_payload["hourly"]["time"][0] = "invalid"

    with pytest.raises(
        ValueError,
        match="Invalid or incomplete hourly timestamps"
    ):

        validate_payload(
            valid_payload,
            start_date,
            end_date,
            weather_config
        )


def test_missing_values_allowed(
    valid_payload,
    start_date,
    end_date,
    weather_config
):

    valid_payload["hourly"]["temperature_2m"][0] = None

    result = validate_payload(
        valid_payload,
        start_date,
        end_date,
        weather_config
    )

    assert result["total_missing_values"] == 1

    assert result["missing_values"]["temperature_2m"] == 1


def test_missing_values_rejected(
    valid_payload,
    start_date,
    end_date,
    weather_config
):

    weather_config["quality"][
        "allow_missing_values"
    ] = False

    valid_payload["hourly"]["temperature_2m"][0] = None

    with pytest.raises(
        ValueError,
        match="Missing weather values"
    ):

        validate_payload(
            valid_payload,
            start_date,
            end_date,
            weather_config
        )


@pytest.mark.parametrize(
    "invalid_value",
    ["invalid", "5.0", True]
)
def test_non_numeric_values(
    valid_payload,
    start_date,
    end_date,
    weather_config,
    invalid_value
):

    valid_payload["hourly"][
        "temperature_2m"
    ][0] = invalid_value

    with pytest.raises(
        ValueError,
        match="Non-numeric value"
    ):

        validate_payload(
            valid_payload,
            start_date,
            end_date,
            weather_config
        )


@pytest.mark.parametrize(
    "invalid_value",
    [
        float("inf"),
        float("-inf"),
        float("nan")
    ]
)
def test_non_finite_values(
    valid_payload,
    start_date,
    end_date,
    weather_config,
    invalid_value
):

    valid_payload["hourly"][
        "temperature_2m"
    ][0] = invalid_value

    with pytest.raises(
        ValueError,
        match="Non-finite value"
    ):

        validate_payload(
            valid_payload,
            start_date,
            end_date,
            weather_config
        )


@pytest.mark.parametrize(
    "variable, invalid_value",
    [
        ("precipitation", -1),
        ("wind_speed_10m", -1),
        ("wind_speed_100m", -1),
        ("shortwave_radiation", -1),
        ("direct_radiation", -1),
        ("diffuse_radiation", -1),
        ("cloud_cover", 101),
        ("cloud_cover", -1),
        ("wind_direction_100m", 361),
        ("wind_direction_100m", -1)
    ]
)
def test_physical_range_violations(
    valid_payload,
    start_date,
    end_date,
    weather_config,
    variable,
    invalid_value
):

    valid_payload["hourly"][
        variable
    ][0] = invalid_value

    with pytest.raises(
        ValueError,
        match="Physical range violations"
    ):

        validate_payload(
            valid_payload,
            start_date,
            end_date,
            weather_config
        )


def test_negative_temperature_allowed(
    valid_payload,
    start_date,
    end_date,
    weather_config
):

    valid_payload["hourly"]["temperature_2m"][0] = -10

    result = validate_payload(
        valid_payload,
        start_date,
        end_date,
        weather_config
    )

    assert result["schema_validation"] == "passed"


def test_invalid_returned_coordinates(
    valid_payload,
    start_date,
    end_date,
    weather_config
):

    valid_payload["latitude"] = 95

    with pytest.raises(
        ValueError,
        match="Invalid returned grid coordinates"
    ):

        validate_payload(
            valid_payload,
            start_date,
            end_date,
            weather_config
        )


# --------------------------------------------------
# 5. Grid displacement
# --------------------------------------------------

def test_zero_grid_displacement():

    distance = calculate_grid_displacement(
        51.5,
        -1.75,
        51.5,
        -1.75
    )

    assert distance == pytest.approx(0.0)


def test_grid_displacement_distance():

    distance = calculate_grid_displacement(
        51.5,
        -1.75,
        51.6,
        -1.75
    )

    assert distance == pytest.approx(
        11.12,
        abs=0.1
    )


# --------------------------------------------------
# 6. File persistence and metadata
# --------------------------------------------------

def test_successful_download(
    saved_batch,
    mock_session
):

    assert saved_batch.exists()

    mock_session.get.assert_called_once()


def test_metadata_generation(saved_batch):

    metadata_path = saved_batch.with_suffix(
        ".metadata.json"
    )

    assert metadata_path.exists()

    metadata = json.loads(
        metadata_path.read_text(
            encoding="utf-8"
        )
    )

    assert metadata["cluster_id"] == "SOL-001"

    assert metadata["model"] == "era5"

    assert metadata["row_count"] == 24

    assert metadata["measurement_count"] == 216

    assert metadata["schema_validation"] == "passed"

    assert metadata["unit_validation"] == "passed"

    assert metadata["timestamp_validation"] == "passed"


def test_file_checksum(saved_batch):

    metadata = json.loads(
        saved_batch.with_suffix(
            ".metadata.json"
        ).read_text(
            encoding="utf-8"
        )
    )

    actual_checksum = hashlib.sha256(
        saved_batch.read_bytes()
    ).hexdigest()

    assert metadata["sha256"] == actual_checksum


def test_temporary_file_cleanup(saved_batch):

    assert not list(
        saved_batch.parent.glob("*.tmp")
    )


# --------------------------------------------------
# 7. Cache validation
# --------------------------------------------------

def test_valid_cache(
    saved_batch,
    location,
    start_date,
    end_date,
    weather_config
):

    params = build_request_parameters(
        location,
        start_date,
        end_date,
        weather_config
    )

    fingerprint = request_fingerprint(
        weather_config["url"],
        params
    )

    assert validate_cached_batch(
        saved_batch,
        saved_batch.with_suffix(".metadata.json"),
        fingerprint,
        start_date,
        end_date,
        weather_config
    )


def test_missing_cache_metadata(
    saved_batch,
    start_date,
    end_date,
    weather_config
):

    metadata_path = saved_batch.with_suffix(
        ".metadata.json"
    )

    metadata_path.unlink()

    assert not validate_cached_batch(
        saved_batch,
        metadata_path,
        "test-fingerprint",
        start_date,
        end_date,
        weather_config
    )


def test_corrupted_cache(
    saved_batch,
    start_date,
    end_date,
    weather_config
):

    metadata_path = saved_batch.with_suffix(
        ".metadata.json"
    )

    metadata = json.loads(
        metadata_path.read_text(
            encoding="utf-8"
        )
    )

    saved_batch.write_text(
        "corrupted data",
        encoding="utf-8"
    )

    assert not validate_cached_batch(
        saved_batch,
        metadata_path,
        metadata["request_fingerprint"],
        start_date,
        end_date,
        weather_config
    )


def test_cache_fingerprint_mismatch(
    saved_batch,
    start_date,
    end_date,
    weather_config
):

    assert not validate_cached_batch(
        saved_batch,
        saved_batch.with_suffix(".metadata.json"),
        "incorrect-fingerprint",
        start_date,
        end_date,
        weather_config
    )


def test_existing_batch_reuse(
    saved_batch,
    location,
    start_date,
    end_date,
    weather_config,
    mock_session
):

    mock_session.reset_mock()

    original_bytes = saved_batch.read_bytes()

    result = ingest_weather_batch(
        location,
        start_date,
        end_date,
        weather_config,
        mock_session
    )

    assert result == saved_batch

    assert result.read_bytes() == original_bytes

    mock_session.get.assert_not_called()


def test_forced_refresh(
    saved_batch,
    location,
    start_date,
    end_date,
    weather_config,
    mock_session
):

    mock_session.reset_mock()

    result = ingest_weather_batch(
        location,
        start_date,
        end_date,
        weather_config,
        mock_session,
        force=True
    )

    assert result == saved_batch

    mock_session.get.assert_called_once()


def test_corrupted_cache_redownload(
    saved_batch,
    location,
    start_date,
    end_date,
    weather_config,
    mock_session
):

    saved_batch.write_text(
        "corrupted",
        encoding="utf-8"
    )

    mock_session.reset_mock()

    result = ingest_weather_batch(
        location,
        start_date,
        end_date,
        weather_config,
        mock_session
    )

    assert result == saved_batch

    mock_session.get.assert_called_once()

    payload = json.loads(
        result.read_bytes()
    )

    assert "hourly" in payload


# --------------------------------------------------
# 8. Failure handling
# --------------------------------------------------

def test_http_failure(
    tmp_path,
    monkeypatch,
    location,
    start_date,
    end_date,
    weather_config,
    mock_session
):

    monkeypatch.setattr(
        weather,
        "ROOT_DIR",
        tmp_path
    )

    mock_session.get.return_value.raise_for_status.side_effect = (
        requests.HTTPError("Service unavailable")
    )

    with pytest.raises(requests.HTTPError):

        ingest_weather_batch(
            location,
            start_date,
            end_date,
            weather_config,
            mock_session
        )

    raw_directory = (
        tmp_path
        / weather_config["raw_directory"]
    )

    assert not list(raw_directory.glob("*.json"))

    assert not list(raw_directory.glob("*.tmp"))


def test_invalid_refresh_preserves_existing_data(
    saved_batch,
    location,
    start_date,
    end_date,
    weather_config,
    mock_session
):

    original_raw = saved_batch.read_bytes()

    metadata_path = saved_batch.with_suffix(
        ".metadata.json"
    )

    original_metadata = metadata_path.read_bytes()

    mock_session.get.return_value.content = (
        json.dumps({
            "invalid": "payload"
        }).encode("utf-8")
    )

    with pytest.raises(ValueError):

        ingest_weather_batch(
            location,
            start_date,
            end_date,
            weather_config,
            mock_session,
            force=True
        )

    assert saved_batch.read_bytes() == original_raw

    assert metadata_path.read_bytes() == original_metadata


def test_grid_displacement_warning(
    tmp_path,
    monkeypatch,
    location,
    start_date,
    end_date,
    weather_config,
    mock_session,
    valid_payload,
    caplog
):

    monkeypatch.setattr(
        weather,
        "ROOT_DIR",
        tmp_path
    )

    valid_payload["latitude"] = 53.0

    mock_session.get.return_value.content = (
        json.dumps(valid_payload).encode("utf-8")
    )

    path = ingest_weather_batch(
        location,
        start_date,
        end_date,
        weather_config,
        mock_session
    )

    metadata = json.loads(
        path.with_suffix(
            ".metadata.json"
        ).read_text(
            encoding="utf-8"
        )
    )

    assert metadata["grid_displacement_warning"] is True

    assert "exceeds threshold" in caplog.text


# --------------------------------------------------
# 9. Ingestion orchestration
# --------------------------------------------------

def test_selected_cluster_ingestion(
    catalogue_file,
    monkeypatch,
    weather_config,
    mock_session
):

    monkeypatch.setattr(
        weather,
        "load_config",
        lambda: {
            "sources": {
                "weather": weather_config
            }
        }
    )

    context = Mock()

    context.__enter__ = Mock(
        return_value=mock_session
    )

    context.__exit__ = Mock(
        return_value=False
    )

    monkeypatch.setattr(
        weather,
        "create_session",
        lambda: context
    )

    paths = ingest_weather(
        start_date="2025-01-01",
        end_date="2025-01-01",
        cluster_ids=["SOL-001"]
    )

    assert len(paths) == 1

    assert paths[0].exists()

    mock_session.get.assert_called_once()


def test_unknown_cluster_rejection(
    catalogue_file,
    monkeypatch,
    weather_config
):

    monkeypatch.setattr(
        weather,
        "load_config",
        lambda: {
            "sources": {
                "weather": weather_config
            }
        }
    )

    with pytest.raises(
        ValueError,
        match="Unknown cluster IDs"
    ):

        ingest_weather(
            start_date="2025-01-01",
            end_date="2025-01-01",
            cluster_ids=["UNKNOWN"]
        )