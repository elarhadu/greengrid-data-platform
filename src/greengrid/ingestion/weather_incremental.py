import argparse
import json
import logging

from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from greengrid.ingestion.weather import (
    generate_monthly_batches,
    ingest_weather,
    load_weather_locations,
)

from greengrid.utils.config import ROOT_DIR, load_config

from greengrid.utils.watermark import (
    load_watermark,
    save_watermark,
)


logger = logging.getLogger(__name__)


# 1. Determine the latest eligible observation date.

def calculate_eligible_date(
    current_date: date,
    availability_lag_days: int,
) -> date:

    if availability_lag_days < 1:
        raise ValueError(
            "Availability lag must be at least one day."
        )

    return current_date - timedelta(
        days=availability_lag_days
    )


# 2. Calculate the incremental extraction windows.

def calculate_incremental_windows(
    watermark: date,
    eligible_date: date,
    overlap_days: int,
    historical_start: date,
) -> dict[str, tuple[date, date] | None]:

    if overlap_days < 0:
        raise ValueError(
            "Overlap days cannot be negative."
        )

    if watermark < historical_start:
        raise ValueError(
            "Watermark precedes historical coverage."
        )

    windows: dict[str, tuple[date, date] | None] = {
    "new": None,
    "refresh": None,
    }

    if eligible_date <= watermark:
        return windows

    windows["new"] = (
        watermark + timedelta(days=1),
        eligible_date,
    )

    if overlap_days > 0:

        refresh_start = max(
            historical_start,
            watermark - timedelta(days=overlap_days - 1),
        )

        windows["refresh"] = (
            refresh_start,
            watermark,
        )

    return windows


# 3. Validate the completed extraction window.

def validate_completed_window(
    paths: list[Path],
    cluster_ids: list[str],
    start_date: date,
    end_date: date,
) -> None:

    expected_windows = list(
        generate_monthly_batches(
            start_date.isoformat(),
            end_date.isoformat(),
        )
    )

    expected_keys = {
        (
            cluster_id,
            start.isoformat(),
            end.isoformat(),
        )
        for cluster_id in cluster_ids
        for start, end in expected_windows
    }

    if len(paths) != len(expected_keys):
        raise ValueError(
            f"Expected {len(expected_keys)} batches, "
            f"received {len(paths)}."
        )

    if len(set(paths)) != len(paths):
        raise ValueError(
            "Duplicate batch paths detected."
        )

    observed_keys = set()

    for path in paths:

        if not path.is_file():
            raise FileNotFoundError(path)

        metadata_path = path.with_suffix(
            ".metadata.json"
        )

        if not metadata_path.is_file():
            raise FileNotFoundError(metadata_path)

        metadata = json.loads(
            metadata_path.read_text(encoding="utf-8")
        )

        parameters = metadata["request_parameters"]

        batch_start = date.fromisoformat(
            parameters["start_date"]
        )

        batch_end = date.fromisoformat(
            parameters["end_date"]
        )

        batch_key = (
            metadata["cluster_id"],
            batch_start.isoformat(),
            batch_end.isoformat(),
        )

        if batch_key in observed_keys:
            raise ValueError(
                f"Duplicate batch identity: {batch_key}"
            )

        observed_keys.add(batch_key)

        expected_rows = (
            (batch_end - batch_start).days + 1
        ) * 24

        if metadata["row_count"] != expected_rows:
            raise ValueError(
                f"Incomplete hourly coverage: {path.name}"
            )

        for validation in [
            "schema_validation",
            "unit_validation",
            "timestamp_validation",
        ]:

            if metadata.get(validation) != "passed":
                raise ValueError(
                    f"{validation} failed: {path.name}"
                )

        if metadata["total_missing_values"] != 0:
            raise ValueError(
                f"Missing weather measurements: {path.name}"
            )

        if any(metadata["range_violations"].values()):
            raise ValueError(
                f"Measurement range violations: {path.name}"
            )

    missing = expected_keys - observed_keys
    unexpected = observed_keys - expected_keys

    if missing or unexpected:
        raise ValueError(
            "Batch coverage mismatch | "
            f"missing={len(missing)} | "
            f"unexpected={len(unexpected)}"
        )

    logger.info(
        "Extraction window validated | "
        "start=%s | end=%s | batches=%s",
        start_date,
        end_date,
        len(paths),
    )


# 4. Execute a single extraction window.

def execute_window(
    start_date: date,
    end_date: date,
    cluster_ids: list[str],
    force: bool = False,
) -> list[Path]:

    paths = ingest_weather(
        start_date=start_date.isoformat(),
        end_date=end_date.isoformat(),
        cluster_ids=cluster_ids,
        force=force,
    )

    validate_completed_window(
        paths=paths,
        cluster_ids=cluster_ids,
        start_date=start_date,
        end_date=end_date,
    )

    return paths


# 5. Incremental ingestion controller.

def ingest_weather_incremental(
    as_of_date: date | None = None,
    dry_run: bool = False,
) -> list[Path]:

    config = load_config()["sources"]["weather"]
    incremental = config["incremental"]

    state_path = ROOT_DIR / incremental["state_file"]

    historical_start = date.fromisoformat(
        config["historical"]["start_date"]
    )

    current_date = (
        as_of_date
        if as_of_date is not None
        else datetime.now(timezone.utc).date()
    )

    watermark = load_watermark(
        state_path=state_path,
        initial_watermark=incremental["initial_watermark"],
    ).date()

    eligible_date = calculate_eligible_date(
        current_date=current_date,
        availability_lag_days=incremental[
            "availability_lag_days"
        ],
    )

    windows = calculate_incremental_windows(
        watermark=watermark,
        eligible_date=eligible_date,
        overlap_days=incremental["overlap_days"],
        historical_start=historical_start,
    )

    logger.info("Current checkpoint: %s", watermark)
    logger.info("Latest eligible date: %s", eligible_date)
    logger.info("New extraction window: %s", windows["new"])
    logger.info("Refresh window: %s", windows["refresh"])

    new_window = windows["new"]
    refresh_window = windows["refresh"]

    if new_window is None:

        logger.info(
            "No new eligible weather observations."
        )

        return []

    locations = load_weather_locations(config)

    cluster_ids = sorted(
        locations["cluster_id"].astype(str).tolist()
    )

    expected_location_count = sum(
        config["sampling"]["clusters"].values()
    )

    if (
        len(cluster_ids) != expected_location_count
        or len(set(cluster_ids)) != expected_location_count
    ):
        raise ValueError(
            "Unexpected weather location catalogue."
        )

    logger.info(
        "Selected weather locations: %s",
        len(cluster_ids),
    )

    new_batches = len(
        list(
            generate_monthly_batches(
                new_window[0].isoformat(),
                new_window[1].isoformat(),
            )
        )
    ) * len(cluster_ids)

    refresh_batches = 0

    if refresh_window is not None:

        refresh_batches = len(
            list(
                generate_monthly_batches(
                    refresh_window[0].isoformat(),
                    refresh_window[1].isoformat(),
                )
            )
        ) * len(cluster_ids)

    logger.info("Expected new batches: %s", new_batches)
    logger.info("Expected refresh batches: %s", refresh_batches)

    if dry_run:

        logger.info(
            "Dry run completed. No downloads or state changes."
        )

        return []

    paths = []

    # Process new data first so cached batches can be
    # reused if a previous execution failed.

    paths.extend(
        execute_window(
            start_date=new_window[0],
            end_date=new_window[1],
            cluster_ids=cluster_ids,
            force=False,
        )
    )

    # Refresh previously processed observation dates.

    if refresh_window is not None:

        paths.extend(
            execute_window(
                start_date=refresh_window[0],
                end_date=refresh_window[1],
                cluster_ids=cluster_ids,
                force=True,
            )
        )

    # Advance the checkpoint only after both windows pass.

    new_watermark = datetime.combine(
        eligible_date,
        datetime.min.time(),
        tzinfo=timezone.utc,
    )

    save_watermark(
        state_path=state_path,
        watermark=new_watermark,
    )

    logger.info(
        "Incremental weather ingestion completed | "
        "batches=%s | checkpoint=%s",
        len(paths),
        eligible_date,
    )

    return paths


# 6. Command-line interface.

if __name__ == "__main__":

    logging.basicConfig(
        level=logging.INFO,
        format=(
            "%(asctime)s | "
            "%(levelname)s | "
            "%(message)s"
        ),
    )

    parser = argparse.ArgumentParser(
        description="Incremental weather ingestion"
    )

    parser.add_argument(
        "--as-of",
        type=date.fromisoformat,
        default=None,
        help="Override execution date (YYYY-MM-DD)",
    )

    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Display extraction plan without downloading",
    )

    args = parser.parse_args()

    ingest_weather_incremental(
        as_of_date=args.as_of,
        dry_run=args.dry_run,
    )