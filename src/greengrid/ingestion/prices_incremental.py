import argparse
import json
import logging

from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from greengrid.ingestion.prices import (
    build_request_parameters,
    generate_batches,
    ingest_prices,
    validate_cached_batch,
)

from greengrid.utils.config import ROOT_DIR, load_config

from greengrid.utils.watermark import (
    load_watermark,
    save_watermark,
)


logger = logging.getLogger(__name__)


# ============================================================
# 1. AVAILABILITY DATE
# ============================================================

def calculate_eligible_date(
    as_of_date: date,
    availability_lag_days: int,
) -> date:

    if availability_lag_days < 1:
        raise ValueError(
            "Availability lag must be at least one day."
        )

    return as_of_date - timedelta(
        days=availability_lag_days
    )


# ============================================================
# 2. INCREMENTAL WINDOW CALCULATION
# ============================================================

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
            "Watermark cannot precede historical start."
        )

    if eligible_date <= watermark:

        return {
            "new": None,
            "refresh": None,
        }

    new_window = (
        watermark + timedelta(days=1),
        eligible_date,
    )

    refresh_window = None

    if overlap_days > 0:

        refresh_start = max(
            historical_start,
            watermark - timedelta(
                days=overlap_days - 1
            ),
        )

        refresh_window = (
            refresh_start,
            watermark,
        )

    return {
        "new": new_window,
        "refresh": refresh_window,
    }


# ============================================================
# 3. COMPLETED WINDOW VALIDATION
# ============================================================

def validate_completed_window(
    paths: list[Path],
    start_date: date,
    end_date: date,
    config: dict,
) -> dict:

    expected_batches = list(
        generate_batches(
            start_date.isoformat(),
            end_date.isoformat(),
            config["batch_days"],
        )
    )

    expected_files = {
        f"mid_{start:%Y%m%d}_{end:%Y%m%d}.json": (
            start,
            end,
        )
        for start, end in expected_batches
    }

    if len(paths) != len(expected_files):

        raise ValueError(
            "Unexpected number of completed price batches."
        )

    actual_filenames = [
        path.name for path in paths
    ]

    if len(actual_filenames) != len(
        set(actual_filenames)
    ):

        raise ValueError(
            "Duplicate completed batch filenames."
        )

    if set(actual_filenames) != set(expected_files):

        raise ValueError(
            "Completed batch manifest does not match "
            "the expected ingestion window."
        )

    expected_directory = (
        ROOT_DIR / config["raw_directory"]
    ).resolve()

    summary = {
        "batch_count": len(paths),
        "row_count": 0,
        "expected_records": 0,
        "unique_business_keys": 0,
        "missing_provider_records": 0,
        "expected_settlement_periods": 0,
        "observed_settlement_periods": 0,
        "active_settlement_periods": 0,
        "periods_without_active_price": 0,
        "negative_prices": 0,
        "zero_volumes": 0,
    }

    for path in paths:

        if path.resolve().parent != expected_directory:

            raise ValueError(
                f"Unexpected batch directory: {path}"
            )

        if not path.is_file():

            raise FileNotFoundError(
                f"Missing price batch: {path}"
            )

        metadata_path = path.with_suffix(
            ".metadata.json"
        )

        if not metadata_path.is_file():

            raise FileNotFoundError(
                f"Missing batch metadata: {metadata_path}"
            )

        batch_start, batch_end = expected_files[
            path.name
        ]

        parameters = build_request_parameters(
            batch_start,
            batch_end,
            config["settlement_timezone"],
        )

        metadata = json.loads(
            metadata_path.read_text(
                encoding="utf-8"
            )
        )

        metrics = validate_cached_batch(
            file_path=path,
            metadata_path=metadata_path,
            parameters=parameters,
            config=config,
            start_date=batch_start,
            end_date=batch_end,
        )

        # Verify all recalculated quality metrics.

        for metric, value in metrics.items():

            if metadata.get(metric) != value:

                raise ValueError(
                    f"{path.name}: metadata metric "
                    f"mismatch for {metric}."
                )

        expected_metadata = {
            "source": config["name"],
            "provider": config["provider"],
            "dataset": config["dataset"],
            "settlement_start_date": (
                batch_start.isoformat()
            ),
            "settlement_end_date": (
                batch_end.isoformat()
            ),
            "settlement_timezone": (
                config["settlement_timezone"]
            ),
            "storage_timezone": (
                config["storage_timezone"]
            ),
            "data_providers": config["data_providers"],
            "units": config["units"],
        }

        for field, expected_value in (
            expected_metadata.items()
        ):

            if metadata.get(field) != expected_value:

                raise ValueError(
                    f"{path.name}: invalid metadata "
                    f"field {field}."
                )

        ingested_at = datetime.fromisoformat(
            metadata["ingested_at_utc"].replace(
                "Z",
                "+00:00",
            )
        )

        if ingested_at.utcoffset() != timedelta(0):

            raise ValueError(
                f"{path.name}: invalid UTC "
                "ingestion timestamp."
            )

        # Critical validation failures.

        if metrics["empty_response"]:

            raise ValueError(
                f"{path.name}: empty API response."
            )

        if metrics["missing_settlement_periods"] > 0:

            raise ValueError(
                f"{path.name}: entirely missing "
                "settlement periods detected."
            )

        if metrics["unexpected_business_keys"] > 0:

            raise ValueError(
                f"{path.name}: unexpected "
                "business keys detected."
            )

        if metrics["conflicting_business_keys"] > 0:

            raise ValueError(
                f"{path.name}: conflicting "
                "business keys detected."
            )

        if metrics["repeated_business_keys"] > 0:

            raise ValueError(
                f"{path.name}: repeated "
                "business keys detected."
            )

        for validation in [
            "schema_validation",
            "timestamp_validation",
            "numeric_validation",
        ]:

            if metrics[validation] != "passed":

                raise ValueError(
                    f"{path.name}: "
                    f"{validation} failed."
                )

        # Non-critical coverage exceptions.

        if metrics["missing_provider_records"] > 0:

            logger.warning(
                "%s: %s missing provider records",
                path.name,
                metrics["missing_provider_records"],
            )

        if metrics["periods_without_active_price"] > 0:

            logger.warning(
                "%s: %s periods without active prices",
                path.name,
                metrics["periods_without_active_price"],
            )

        if metrics["nonzero_price_zero_volume"] > 0:

            logger.warning(
                "%s: %s non-zero prices with zero volume",
                path.name,
                metrics["nonzero_price_zero_volume"],
            )

        for metric in summary:

            if metric == "batch_count":
                continue

            summary[metric] += metrics[metric]

        logger.info(
            "Validated batch %s: %s records",
            path.name,
            f"{metrics['row_count']:,}",
        )

    return {
        **summary,
        "record_completeness_pct": (
            summary["unique_business_keys"]
            / summary["expected_records"]
            * 100
        ),
        "active_price_coverage_pct": (
            summary["active_settlement_periods"]
            / summary["expected_settlement_periods"]
            * 100
        ),
    }


# ============================================================
# 4. WINDOW EXECUTION
# ============================================================

def execute_window(
    window: tuple[date, date],
    config: dict,
    force: bool = False,
) -> dict:

    start_date, end_date = window

    logger.info(
        "Executing %s window: %s to %s",
        "refresh" if force else "new ingestion",
        start_date,
        end_date,
    )

    paths = ingest_prices(
        start_date=start_date.isoformat(),
        end_date=end_date.isoformat(),
        force=force,
    )

    summary = validate_completed_window(
        paths=paths,
        start_date=start_date,
        end_date=end_date,
        config=config,
    )

    logger.info(
        "Window validation completed: %s batches, "
        "%s records",
        summary["batch_count"],
        f"{summary['row_count']:,}",
    )

    logger.info(
        "Record completeness: %.6f%%",
        summary["record_completeness_pct"],
    )

    logger.info(
        "Active price coverage: %.6f%%",
        summary["active_price_coverage_pct"],
    )

    return summary


# ============================================================
# 5. INCREMENTAL INGESTION CONTROLLER
# ============================================================

def ingest_prices_incremental(
    as_of_date: date | None = None,
    dry_run: bool = False,
) -> dict:

    config = load_config()["sources"]["prices"]

    incremental_config = config["incremental"]

    historical_start = date.fromisoformat(
        config["historical"]["start_date"]
    )

    state_path = (
        ROOT_DIR / incremental_config["state_file"]
    )

    availability_lag_days = incremental_config[
        "availability_lag_days"
    ]

    overlap_days = incremental_config[
        "overlap_days"
    ]

    settlement_timezone = ZoneInfo(
        config["settlement_timezone"]
    )

    if as_of_date is None:

        as_of_date = datetime.now(
            settlement_timezone
        ).date()

    watermark_timestamp = load_watermark(
        state_path,
        incremental_config["initial_watermark"],
    )

    # UTC midnight represents a settlement-date label.
    # It is not the actual start of a local settlement day.

    if watermark_timestamp.time() != time.min:

        raise ValueError(
            "Price watermark must represent "
            "a UTC midnight date label."
        )

    watermark = watermark_timestamp.date()

    eligible_date = calculate_eligible_date(
        as_of_date=as_of_date,
        availability_lag_days=availability_lag_days,
    )

    windows = calculate_incremental_windows(
        watermark=watermark,
        eligible_date=eligible_date,
        overlap_days=overlap_days,
        historical_start=historical_start,
    )

    new_window = windows["new"]

    refresh_window = windows["refresh"]

    logger.info(
        "Starting incremental MID ingestion"
    )

    logger.info(
        "As-of date: %s",
        as_of_date,
    )

    logger.info(
        "Current watermark: %s",
        watermark,
    )

    logger.info(
        "Latest eligible settlement date: %s",
        eligible_date,
    )

    logger.info(
        "Availability lag: %s day(s)",
        availability_lag_days,
    )

    logger.info(
        "Refresh overlap: %s day(s)",
        overlap_days,
    )

    result = {
        "as_of_date": as_of_date.isoformat(),
        "previous_watermark": watermark.isoformat(),
        "eligible_date": eligible_date.isoformat(),
        "new_watermark": watermark.isoformat(),
        "new_window": (
            [value.isoformat() for value in new_window]
            if new_window is not None
            else None
        ),
        "refresh_window": (
            [value.isoformat() for value in refresh_window]
            if refresh_window is not None
            else None
        ),
        "new_summary": None,
        "refresh_summary": None,
        "watermark_updated": False,
        "status": "planned",
    }

    if new_window is None:

        logger.info(
            "No new eligible settlement dates. "
            "Nothing to ingest."
        )

        result["status"] = "no_op"

        return result

    logger.info(
        "New ingestion window: %s to %s",
        new_window[0],
        new_window[1],
    )

    if refresh_window is not None:

        logger.info(
            "Refresh window: %s to %s",
            refresh_window[0],
            refresh_window[1],
        )

    if dry_run:

        logger.info(
            "Dry run enabled. "
            "No downloads or watermark changes."
        )

        result["status"] = "dry_run"

        return result

    try:

        new_summary = execute_window(
            window=new_window,
            config=config,
            force=False,
        )

        refresh_summary = None

        if refresh_window is not None:

            refresh_summary = execute_window(
                window=refresh_window,
                config=config,
                force=True,
            )

        new_watermark = datetime.combine(
            eligible_date,
            time.min,
            tzinfo=timezone.utc,
        )

        save_watermark(
            state_path,
            new_watermark,
        )

    except Exception:

        logger.exception(
            "Incremental price ingestion failed. "
            "Watermark advancement was not completed."
        )

        raise

    result.update({
        "new_summary": new_summary,
        "refresh_summary": refresh_summary,
        "new_watermark": eligible_date.isoformat(),
        "watermark_updated": True,
        "status": "completed",
    })

    logger.info(
        "Watermark advanced from %s to %s",
        watermark,
        eligible_date,
    )

    logger.info(
        "Incremental MID ingestion completed successfully."
    )

    return result


# ============================================================
# 6. COMMAND-LINE INTERFACE
# ============================================================

def main() -> None:

    logging.basicConfig(
        level=logging.INFO,
        format=(
            "%(asctime)s | %(levelname)s | "
            "%(name)s | %(message)s"
        ),
    )

    parser = argparse.ArgumentParser(
        description=(
            "Incrementally ingest Elexon "
            "Market Index Data."
        )
    )

    parser.add_argument(
        "--as-of",
        type=date.fromisoformat,
        default=None,
        help=(
            "Override the current settlement date "
            "(YYYY-MM-DD)."
        ),
    )

    parser.add_argument(
        "--dry-run",
        action="store_true",
        help=(
            "Display planned ingestion windows "
            "without downloading data or updating state."
        ),
    )

    args = parser.parse_args()

    result = ingest_prices_incremental(
        as_of_date=args.as_of,
        dry_run=args.dry_run,
    )

    print(
        json.dumps(
            result,
            indent=4,
            allow_nan=False,
        )
    )


if __name__ == "__main__":

    main()