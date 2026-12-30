import argparse
import hashlib
import json
import logging
import math
import time

from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Iterator

import pandas as pd
import requests

from pyproj import Geod

from greengrid.utils.config import ROOT_DIR, load_config
from greengrid.utils.http import create_session


logger = logging.getLogger(__name__)

GEOD = Geod(ellps="WGS84")


# 1. Generate monthly extraction windows.

def generate_monthly_batches(
    start_date: str,
    end_date: str
) -> Iterator[tuple[date, date]]:

    start = date.fromisoformat(start_date)
    end = date.fromisoformat(end_date)

    if start > end:
        raise ValueError(
            "Start date must not be after end date."
        )

    current = start

    while current <= end:

        if current.month == 12:
            next_month = date(
                current.year + 1, 1, 1
            )
        else:
            next_month = date(
                current.year,
                current.month + 1,
                1
            )

        batch_end = min(
            next_month - timedelta(days=1),
            end
        )

        yield current, batch_end

        current = batch_end + timedelta(days=1)


# 2. Load and validate the location catalogue.

def load_weather_locations(
    config: dict
) -> pd.DataFrame:

    path = (
        ROOT_DIR
        / config["location_directory"]
        / "weather_locations.csv"
    )

    if not path.exists():
        raise FileNotFoundError(
            f"Weather location catalogue not found: {path}"
        )

    locations = pd.read_csv(path)

    required_columns = {
        "cluster_id",
        "technology",
        "latitude",
        "longitude",
        "representative_project_id",
        "representative_site_name",
        "cluster_capacity_mw",
        "technology_capacity_weight"
    }

    missing_columns = (
        required_columns - set(locations.columns)
    )

    if missing_columns:
        raise ValueError(
            f"Missing catalogue columns: {missing_columns}"
        )

    if locations.empty:
        raise ValueError(
            "Weather location catalogue is empty."
        )

    if locations["cluster_id"].isna().any():
        raise ValueError("Missing cluster IDs.")

    if locations["cluster_id"].duplicated().any():
        raise ValueError("Duplicate cluster IDs.")

    for column, lower, upper in [
        ("latitude", -90, 90),
        ("longitude", -180, 180)
    ]:

        values = pd.to_numeric(
            locations[column],
            errors="coerce"
        )

        if not values.between(lower, upper).all():
            raise ValueError(
                f"Invalid catalogue {column}."
            )

        locations[column] = values

    unsupported = (
        set(locations["technology"])
        - set(config["cell_selection"])
    )

    if unsupported:
        raise ValueError(
            f"Unsupported technologies: {unsupported}"
        )

    return locations.sort_values(
        "cluster_id"
    ).reset_index(drop=True)


# 3. Construct API request parameters.

def build_request_parameters(
    location: dict,
    start: date,
    end: date,
    config: dict
) -> dict:

    technology = location["technology"]

    params = {
        "latitude": float(location["latitude"]),
        "longitude": float(location["longitude"]),
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "hourly": ",".join(
            config["hourly_variables"]
        ),
        "timezone": config["timezone"],
        "models": config["model"],
        "wind_speed_unit": config["wind_speed_unit"],
        "temperature_unit": config["temperature_unit"],
        "precipitation_unit": config["precipitation_unit"],
        "cell_selection": config[
            "cell_selection"
        ][technology]
    }

    if technology == "Wind Offshore":
        params["elevation"] = "nan"

    return params


# 4. Generate a deterministic request fingerprint.

def request_fingerprint(
    url: str,
    params: dict
) -> str:

    request_definition = {
        "url": url,
        "parameters": params
    }

    canonical = json.dumps(
        request_definition,
        sort_keys=True,
        separators=(",", ":")
    )

    return hashlib.sha256(
        canonical.encode("utf-8")
    ).hexdigest()


# 5. Validate the weather response.

def validate_payload(
    payload: object,
    start: date,
    end: date,
    config: dict
) -> dict:

    if not isinstance(payload, dict):
        raise ValueError(
            "Weather response must be a JSON object."
        )

    if payload.get("error"):
        raise ValueError(
            payload.get("reason", "Weather API error")
        )

    required_fields = {
        "latitude",
        "longitude",
        "utc_offset_seconds",
        "hourly",
        "hourly_units"
    }

    missing_fields = (
        required_fields - set(payload)
    )

    if missing_fields:
        raise ValueError(
            f"Missing response fields: {missing_fields}"
        )

    if payload["utc_offset_seconds"] != 0:
        raise ValueError(
            "Weather response must use UTC."
        )

    latitude = float(payload["latitude"])
    longitude = float(payload["longitude"])

    if not (
        -90 <= latitude <= 90
        and -180 <= longitude <= 180
    ):
        raise ValueError(
            "Invalid returned grid coordinates."
        )

    hourly = payload["hourly"]
    units = payload["hourly_units"]

    if not isinstance(hourly, dict):
        raise ValueError(
            "Hourly data must be a JSON object."
        )

    if not isinstance(units, dict):
        raise ValueError(
            "Hourly units must be a JSON object."
        )

    variables = config["hourly_variables"]

    required_hourly = ["time", *variables]

    expected_hours = (
        (end - start).days + 1
    ) * 24

    for field in required_hourly:

        if field not in hourly:
            raise ValueError(
                f"Missing hourly field: {field}"
            )

        if not isinstance(hourly[field], list):
            raise ValueError(
                f"Hourly field must be an array: {field}"
            )

        if len(hourly[field]) != expected_hours:
            raise ValueError(
                f"Incorrect array length: {field}"
            )

        expected_unit = config[
            "expected_units"
        ][field]

        if units.get(field) != expected_unit:
            raise ValueError(
                f"Unexpected unit for {field}: "
                f"{units.get(field)}"
            )

    expected_timestamps = pd.date_range(
        start=start.isoformat(),
        periods=expected_hours,
        freq="h",
        tz="UTC"
    )

    actual_timestamps = pd.DatetimeIndex(
    pd.to_datetime(
        hourly["time"],
        format="%Y-%m-%dT%H:%M",
        utc=True,
        errors="coerce"
    )
    )

    if not actual_timestamps.equals(
        expected_timestamps
    ):
        raise ValueError(
            "Invalid or incomplete hourly timestamps."
        )

    missing_counts = {}
    range_violations = {}

    non_negative = {
        "precipitation",
        "wind_speed_10m",
        "wind_speed_100m",
        "shortwave_radiation",
        "direct_radiation",
        "diffuse_radiation"
    }

    for variable in variables:

        missing_count = 0
        violation_count = 0

        for value in hourly[variable]:

            if value is None:
                missing_count += 1
                continue

            if (
                isinstance(value, bool)
                or not isinstance(value, (int, float))
            ):
                raise ValueError(
                    f"Non-numeric value in {variable}"
                )

            if not math.isfinite(value):
                raise ValueError(
                    f"Non-finite value in {variable}"
                )

            if variable in non_negative and value < 0:
                violation_count += 1

            if (
                variable == "cloud_cover"
                and not 0 <= value <= 100
            ):
                violation_count += 1

            if (
                variable == "wind_direction_100m"
                and not 0 <= value <= 360
            ):
                violation_count += 1

        missing_counts[variable] = missing_count
        range_violations[variable] = violation_count

    total_missing = sum(
        missing_counts.values()
    )

    total_violations = sum(
        range_violations.values()
    )

    if (
        total_missing
        and not config["quality"]["allow_missing_values"]
    ):
        raise ValueError(
            "Missing weather values are not permitted."
        )

    if total_violations:
        raise ValueError(
            f"Physical range violations: {range_violations}"
        )

    return {
        "row_count": expected_hours,
        "variable_count": len(variables),
        "measurement_count": (
            expected_hours * len(variables)
        ),
        "missing_values": missing_counts,
        "total_missing_values": total_missing,
        "range_violations": range_violations,
        "schema_validation": "passed",
        "unit_validation": "passed",
        "timestamp_validation": "passed"
    }


# 6. Calculate grid displacement.

def calculate_grid_displacement(
    requested_latitude: float,
    requested_longitude: float,
    returned_latitude: float,
    returned_longitude: float
) -> float:

    _, _, distance = GEOD.inv(
        requested_longitude,
        requested_latitude,
        returned_longitude,
        returned_latitude
    )

    return float(distance) / 1000


# 7. Validate previously downloaded files.

def validate_cached_batch(
    raw_path: Path,
    metadata_path: Path,
    fingerprint: str,
    start: date,
    end: date,
    config: dict
) -> bool:

    if not (
        raw_path.exists()
        and metadata_path.exists()
    ):
        return False

    try:

        metadata = json.loads(
            metadata_path.read_text(
                encoding="utf-8"
            )
        )

        raw_bytes = raw_path.read_bytes()

        checksum = hashlib.sha256(
            raw_bytes
        ).hexdigest()

        if metadata["request_fingerprint"] != fingerprint:
            raise ValueError(
                "Request fingerprint mismatch."
            )

        if metadata["sha256"] != checksum:
            raise ValueError(
                "Raw file checksum mismatch."
            )

        payload = json.loads(raw_bytes)

        validation = validate_payload(
            payload,
            start,
            end,
            config
        )

        if metadata["row_count"] != validation["row_count"]:
            raise ValueError(
                "Cached row count mismatch."
            )

        return True

    except (
        OSError,
        ValueError,
        KeyError,
        TypeError
    ) as error:

        logger.warning(
            "Invalid cached batch %s: %s",
            raw_path.name,
            error
        )

        return False


# 8. Ingest a single location and monthly batch.

def ingest_weather_batch(
    location: dict,
    start: date,
    end: date,
    config: dict,
    session: requests.Session,
    force: bool = False
) -> Path:

    raw_directory = (
        ROOT_DIR / config["raw_directory"]
    )

    raw_directory.mkdir(
        parents=True,
        exist_ok=True
    )

    params = build_request_parameters(
        location,
        start,
        end,
        config
    )

    fingerprint = request_fingerprint(
        config["url"],
        params
    )

    cluster_id = location["cluster_id"]

    filename = (
        f"weather_{cluster_id}_"
        f"{start:%Y%m%d}_{end:%Y%m%d}_"
        f"{fingerprint[:16]}.json"
    )

    raw_path = raw_directory / filename

    metadata_path = raw_path.with_suffix(
        ".metadata.json"
    )

    raw_temp = raw_path.with_suffix(".tmp")

    metadata_temp = metadata_path.with_suffix(
        ".tmp"
    )

    if not force and validate_cached_batch(
        raw_path,
        metadata_path,
        fingerprint,
        start,
        end,
        config
    ):

        logger.info(
            "Reusing validated batch: %s",
            filename
        )

        return raw_path

    try:

        logger.info(
            "Downloading %s: %s to %s",
            cluster_id,
            start,
            end
        )

        response = session.get(
            config["url"],
            params=params,
            timeout=config["timeout"]
        )

        response.raise_for_status()

        raw_bytes = response.content

        payload = json.loads(raw_bytes)

        validation = validate_payload(
            payload,
            start,
            end,
            config
        )

        displacement = calculate_grid_displacement(
            float(location["latitude"]),
            float(location["longitude"]),
            float(payload["latitude"]),
            float(payload["longitude"])
        )

        threshold = config["quality"][
            "grid_displacement_warning_km"
        ]

        displacement_warning = (
            displacement > threshold
        )

        if displacement_warning:

            logger.warning(
                "%s grid displacement %.2f km "
                "exceeds threshold %.2f km",
                cluster_id,
                displacement,
                threshold
            )

        if validation["total_missing_values"]:

            logger.warning(
                "%s contains %s missing weather values",
                cluster_id,
                validation["total_missing_values"]
            )

        metadata = {
            "source": config["name"],
            "provider": config["provider"],
            "source_url": config["url"],
            "licence": config["licence"],
            "attribution": config["attribution"],
            "model": config["model"],
            "cluster_id": cluster_id,
            "technology": location["technology"],
            "representative_project_id": str(
                location["representative_project_id"]
            ),
            "representative_site_name": location[
                "representative_site_name"
            ],
            "cluster_capacity_mw": float(
                location["cluster_capacity_mw"]
            ),
            "technology_capacity_weight": float(
                location["technology_capacity_weight"]
            ),
            "request_parameters": params,
            "request_fingerprint": fingerprint,
            "requested_latitude": params["latitude"],
            "requested_longitude": params["longitude"],
            "returned_latitude": payload["latitude"],
            "returned_longitude": payload["longitude"],
            "returned_elevation": payload.get("elevation"),
            "grid_displacement_km": round(
                displacement, 4
            ),
            "grid_displacement_warning": (
                displacement_warning
            ),
            "hourly_units": payload["hourly_units"],
            "ingested_at_utc": datetime.now(
                timezone.utc
            ).isoformat(),
            "filename": filename,
            "file_size_bytes": len(raw_bytes),
            "sha256": hashlib.sha256(
                raw_bytes
            ).hexdigest(),
            **validation
        }

        raw_temp.write_bytes(raw_bytes)

        metadata_temp.write_text(
            json.dumps(
                metadata,
                indent=4,
                ensure_ascii=False
            ),
            encoding="utf-8"
        )

        raw_temp.replace(raw_path)

        metadata_temp.replace(metadata_path)

        logger.info(
            "Saved %s | rows=%s | grid=%.2f km",
            filename,
            validation["row_count"],
            displacement
        )

        return raw_path

    except Exception:

        logger.exception(
            "Weather ingestion failed: %s",
            filename
        )

        raise

    finally:

        raw_temp.unlink(missing_ok=True)

        metadata_temp.unlink(missing_ok=True)

        delay = float(
            config["request_delay_seconds"]
        )

        if delay > 0:
            time.sleep(delay)


# 9. Orchestrate historical weather extraction.

def ingest_weather(
    start_date: str,
    end_date: str,
    cluster_ids: list[str] | None = None,
    force: bool = False
) -> list[Path]:

    config = load_config()["sources"]["weather"]

    locations = load_weather_locations(config)

    if cluster_ids is not None:

        unknown_clusters = (
            set(cluster_ids)
            - set(locations["cluster_id"])
        )

        if unknown_clusters:
            raise ValueError(
                f"Unknown cluster IDs: {unknown_clusters}"
            )

        locations = locations[
            locations["cluster_id"].isin(cluster_ids)
        ]

    if locations.empty:
        raise ValueError(
            "No weather locations selected."
        )

    batches = list(
        generate_monthly_batches(
            start_date,
            end_date
        )
    )

    total_batches = (
        len(locations) * len(batches)
    )

    logger.info(
        "Weather ingestion started | "
        "locations=%s | monthly_windows=%s | batches=%s",
        len(locations),
        len(batches),
        total_batches
    )

    paths = []

    with create_session() as session:

        for _, row in locations.iterrows():

            location = row.to_dict()

            for start, end in batches:

                path = ingest_weather_batch(
                    location=location,
                    start=start,
                    end=end,
                    config=config,
                    session=session,
                    force=force
                )

                paths.append(path)

                logger.info(
                    "Progress: %s/%s batches",
                    len(paths),
                    total_batches
                )

    logger.info(
        "Weather ingestion completed | batches=%s",
        len(paths)
    )

    return paths


# 10. Command-line interface.

if __name__ == "__main__":

    logging.basicConfig(
        level=logging.INFO,
        format=(
            "%(asctime)s | "
            "%(levelname)s | "
            "%(message)s"
        )
    )

    parser = argparse.ArgumentParser(
        description="Historical weather ingestion"
    )

    parser.add_argument(
        "--start",
        required=True,
        help="Start date (YYYY-MM-DD)"
    )

    parser.add_argument(
        "--end",
        required=True,
        help="End date (YYYY-MM-DD)"
    )

    parser.add_argument(
        "--clusters",
        nargs="+",
        default=None,
        help="Optional cluster IDs to ingest"
    )

    parser.add_argument(
        "--force",
        action="store_true",
        help="Refresh existing weather batches"
    )

    args = parser.parse_args()

    ingest_weather(
        start_date=args.start,
        end_date=args.end,
        cluster_ids=args.clusters,
        force=args.force
    )