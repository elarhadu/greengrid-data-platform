import argparse
import hashlib
import json
import logging
import math

from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Iterator

import pandas as pd
import requests

from greengrid.utils.config import ROOT_DIR, load_config
from greengrid.utils.http import create_session


logger = logging.getLogger(__name__)

BUSINESS_KEY = (
    "settlementDate",
    "settlementPeriod",
    "dataProvider",
)


# ============================================================
# 1. BATCH GENERATION
# ============================================================

def generate_batches(
    start_date: str,
    end_date: str,
    batch_days: int,
) -> Iterator[tuple[date, date]]:

    start = date.fromisoformat(start_date)
    end = date.fromisoformat(end_date)

    if start > end:
        raise ValueError(
            "Start date must not be after end date."
        )

    if batch_days < 1:
        raise ValueError(
            "Batch size must be at least one day."
        )

    current = start

    while current <= end:

        batch_end = min(
            current + timedelta(days=batch_days - 1),
            end,
        )

        yield current, batch_end

        current = batch_end + timedelta(days=1)


# ============================================================
# 2. SETTLEMENT CALENDAR
# ============================================================

def build_settlement_calendar(
    start_date: date,
    end_date: date,
    settlement_timezone: str = "Europe/London",
) -> pd.DataFrame:

    if start_date > end_date:
        raise ValueError(
            "Start date must not be after end date."
        )

    local_start = (
        pd.Timestamp(start_date)
        .tz_localize(settlement_timezone)
    )

    local_end = (
        pd.Timestamp(end_date + timedelta(days=1))
        .tz_localize(settlement_timezone)
    )

    timestamps = pd.date_range(
        start=local_start.tz_convert("UTC"),
        end=local_end.tz_convert("UTC"),
        freq="30min",
        inclusive="left",
    )

    calendar = pd.DataFrame({
        "timestamp": timestamps,
    })

    calendar["settlementDate"] = (
        calendar["timestamp"]
        .dt.tz_convert(settlement_timezone)
        .dt.strftime("%Y-%m-%d")
    )

    calendar["settlementPeriod"] = (
        calendar.groupby("settlementDate")
        .cumcount()
        + 1
    )

    return calendar


def build_request_parameters(
    start_date: date,
    end_date: date,
    settlement_timezone: str = "Europe/London",
) -> dict[str, str]:

    calendar = build_settlement_calendar(
        start_date,
        end_date,
        settlement_timezone,
    )

    return {
        "from": calendar["timestamp"].iloc[0].strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        ),
        "to": calendar["timestamp"].iloc[-1].strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        ),
    }


# ============================================================
# 3. NUMERIC VALIDATION
# ============================================================

def validate_numeric(
    value: object,
    field: str,
    row_number: int,
) -> float:

    if isinstance(value, bool) or not isinstance(
        value,
        (int, float),
    ):
        raise ValueError(
            f"Row {row_number}: invalid {field}."
        )

    numeric = float(value)

    if not math.isfinite(numeric):
        raise ValueError(
            f"Row {row_number}: non-finite {field}."
        )

    return numeric


# ============================================================
# 4. PAYLOAD VALIDATION
# ============================================================

def validate_payload(
    payload: object,
    config: dict,
    start_date: date,
    end_date: date,
) -> dict:

    if not isinstance(payload, list):
        raise ValueError(
            "MID response must be a JSON array."
        )

    required_columns = set(
        config["required_columns"]
    )

    providers: list[str] = config["data_providers"]
    quality = config["quality"]

    calendar = build_settlement_calendar(
        start_date,
        end_date,
        config["settlement_timezone"],
    )

    # Explicit typing avoids pandas Scalar inference issues.
    expected_calendar: dict[
        tuple[str, int],
        pd.Timestamp,
    ] = {
        (settlement_date, period): timestamp
        for settlement_date, period, timestamp in zip(
            calendar["settlementDate"].tolist(),
            calendar["settlementPeriod"].tolist(),
            calendar["timestamp"].tolist(),
            strict=True,
        )
    }

    expected_keys: set[tuple[str, int, str]] = {
        (settlement_date, period, provider)
        for settlement_date, period in expected_calendar
        for provider in providers
    }

    observed_keys: set[tuple[str, int, str]] = set()

    active_keys: set[tuple[str, int, str]] = set()

    seen_records: set[str] = set()

    key_versions: dict[
        tuple[str, int, str],
        set[tuple[float, float]],
    ] = {}

    exact_duplicates = 0
    repeated_keys = 0
    negative_prices = 0
    zero_prices = 0
    zero_volumes = 0
    zero_price_positive_volume = 0
    nonzero_price_zero_volume = 0

    # Metrics contain both integer counts and float percentages.
    provider_summary: dict[
        str,
        dict[str, int | float],
    ] = {
        provider: {
            "records": 0,
            "active_records": 0,
            "zero_volume_records": 0,
            "negative_active_prices": 0,
        }
        for provider in providers
    }

    for row_number, record in enumerate(
        payload,
        start=1,
    ):

        if not isinstance(record, dict):
            raise ValueError(
                f"Row {row_number}: expected an object."
            )

        missing_columns = (
            required_columns - set(record)
        )

        if missing_columns:
            raise ValueError(
                f"Row {row_number}: missing columns "
                f"{sorted(missing_columns)}."
            )

        null_columns = [
            column
            for column in required_columns
            if record[column] is None
        ]

        if null_columns:
            raise ValueError(
                f"Row {row_number}: null values in "
                f"{sorted(null_columns)}."
            )

        if record["dataset"] != config["dataset"]:
            raise ValueError(
                f"Row {row_number}: "
                "unexpected dataset identifier."
            )

        provider = record["dataProvider"]

        if provider not in providers:
            raise ValueError(
                f"Row {row_number}: "
                f"unknown data provider {provider}."
            )

        settlement_date = record["settlementDate"]

        if not isinstance(settlement_date, str):
            raise ValueError(
                f"Row {row_number}: "
                "invalid settlement date."
            )

        try:

            parsed_date = date.fromisoformat(
                settlement_date
            )

        except ValueError as exc:

            raise ValueError(
                f"Row {row_number}: "
                "invalid settlement date."
            ) from exc

        if parsed_date.isoformat() != settlement_date:
            raise ValueError(
                f"Row {row_number}: "
                "non-standard settlement date."
            )

        period = record["settlementPeriod"]

        if (
            isinstance(period, bool)
            or not isinstance(period, int)
            or not 1 <= period <= 50
        ):
            raise ValueError(
                f"Row {row_number}: "
                "invalid settlement period."
            )

        calendar_key = (
            settlement_date,
            period,
        )

        if calendar_key not in expected_calendar:
            raise ValueError(
                f"Row {row_number}: settlement period "
                "outside the expected calendar."
            )

        try:

            timestamp = pd.Timestamp(
                record["startTime"]
            )

            if pd.isna(timestamp):
                raise ValueError(
                    "Missing timestamp."
                )

            if timestamp.tzinfo is None:
                raise ValueError(
                    "Timestamp has no timezone."
                )

            timestamp = timestamp.tz_convert("UTC")

        except (ValueError, TypeError) as exc:

            raise ValueError(
                f"Row {row_number}: "
                "invalid start timestamp."
            ) from exc

        if timestamp != expected_calendar[calendar_key]:
            raise ValueError(
                f"Row {row_number}: "
                "settlement timestamp mismatch."
            )

        price = validate_numeric(
            record["price"],
            "price",
            row_number,
        )

        volume = validate_numeric(
            record["volume"],
            "volume",
            row_number,
        )

        if (
            price < 0
            and not quality["allow_negative_prices"]
        ):
            raise ValueError(
                f"Row {row_number}: "
                "negative price not permitted."
            )

        if (
            volume < 0
            and not quality["allow_negative_volume"]
        ):
            raise ValueError(
                f"Row {row_number}: negative volume."
            )

        if (
            volume == 0
            and not quality["allow_zero_volume"]
        ):
            raise ValueError(
                f"Row {row_number}: "
                "zero volume not permitted."
            )

        business_key = (
            settlement_date,
            period,
            provider,
        )

        record_signature = json.dumps(
            record,
            sort_keys=True,
        )

        if record_signature in seen_records:
            exact_duplicates += 1

        seen_records.add(record_signature)

        if business_key in observed_keys:
            repeated_keys += 1

        observed_keys.add(business_key)

        key_versions.setdefault(
            business_key,
            set(),
        ).add((price, volume))

        provider_summary[provider]["records"] += 1

        if price < 0:
            negative_prices += 1

        if price == 0:
            zero_prices += 1

        if volume == 0:

            zero_volumes += 1

            provider_summary[provider][
                "zero_volume_records"
            ] += 1

            if price != 0:
                nonzero_price_zero_volume += 1

        if volume > 0:

            active_keys.add(business_key)

            provider_summary[provider][
                "active_records"
            ] += 1

            if price < 0:

                provider_summary[provider][
                    "negative_active_prices"
                ] += 1

            if price == 0:
                zero_price_positive_volume += 1

    # --------------------------------------------------------
    # Coverage reconciliation
    # --------------------------------------------------------

    missing_keys = expected_keys - observed_keys

    unexpected_keys = observed_keys - expected_keys

    if unexpected_keys:
        raise ValueError(
            "Unexpected business keys detected."
        )

    if (
        missing_keys
        and not quality[
            "allow_missing_provider_records"
        ]
    ):
        raise ValueError(
            "Missing provider records detected."
        )

    conflicting_keys = {
        key
        for key, versions in key_versions.items()
        if len(versions) > 1
    }

    observed_periods = {
        (key[0], key[1])
        for key in observed_keys
    }

    active_periods = {
        (key[0], key[1])
        for key in active_keys
    }

    missing_periods = (
        set(expected_calendar)
        - observed_periods
    )

    periods_without_active_price = (
        set(expected_calendar)
        - active_periods
    )

    for provider in providers:

        provider_observed = {
            key
            for key in observed_keys
            if key[2] == provider
        }

        provider_active = {
            key
            for key in active_keys
            if key[2] == provider
        }

        provider_summary[provider].update({
            "expected_records": len(calendar),
            "unique_records": len(provider_observed),
            "missing_records": (
                len(calendar)
                - len(provider_observed)
            ),
            "unique_active_records": len(
                provider_active
            ),
            "record_completeness_pct": (
                len(provider_observed)
                / len(calendar)
                * 100
            ),
            "active_coverage_pct": (
                len(provider_active)
                / len(calendar)
                * 100
            ),
        })

    return {
        "row_count": len(payload),
        "expected_records": len(expected_keys),
        "unique_business_keys": len(observed_keys),
        "missing_provider_records": len(missing_keys),
        "unexpected_business_keys": len(unexpected_keys),
        "exact_duplicates": exact_duplicates,
        "repeated_business_keys": repeated_keys,
        "conflicting_business_keys": len(conflicting_keys),
        "negative_prices": negative_prices,
        "zero_prices": zero_prices,
        "zero_volumes": zero_volumes,
        "zero_price_positive_volume": (
            zero_price_positive_volume
        ),
        "nonzero_price_zero_volume": (
            nonzero_price_zero_volume
        ),
        "expected_settlement_periods": len(calendar),
        "observed_settlement_periods": len(
            observed_periods
        ),
        "missing_settlement_periods": len(
            missing_periods
        ),
        "active_settlement_periods": len(
            active_periods
        ),
        "periods_without_active_price": len(
            periods_without_active_price
        ),
        "record_completeness_pct": (
            len(observed_keys)
            / len(expected_keys)
            * 100
        ),
        "active_price_coverage_pct": (
            len(active_periods)
            / len(calendar)
            * 100
        ),
        "missing_key_sample": [
            list(key)
            for key in sorted(missing_keys)[:20]
        ],
        "conflicting_key_sample": [
            list(key)
            for key in sorted(conflicting_keys)[:20]
        ],
        "provider_summary": provider_summary,
        "schema_validation": "passed",
        "timestamp_validation": "passed",
        "numeric_validation": "passed",
        "empty_response": len(payload) == 0,
    }


# ============================================================
# 5. ATOMIC FILE WRITING
# ============================================================

def atomic_write(
    path: Path,
    content: bytes,
) -> None:

    temporary_path = path.with_suffix(
        path.suffix + ".tmp"
    )

    try:

        temporary_path.write_bytes(content)

        temporary_path.replace(path)

    finally:

        temporary_path.unlink(missing_ok=True)


# ============================================================
# 6. CACHED BATCH VALIDATION
# ============================================================

def validate_cached_batch(
    file_path: Path,
    metadata_path: Path,
    parameters: dict,
    config: dict,
    start_date: date,
    end_date: date,
) -> dict:

    if not metadata_path.exists():
        raise FileNotFoundError(
            f"Missing metadata: {metadata_path.name}"
        )

    metadata = json.loads(
        metadata_path.read_text(encoding="utf-8")
    )

    raw_bytes = file_path.read_bytes()

    checksum = hashlib.sha256(
        raw_bytes
    ).hexdigest()

    if metadata["sha256"] != checksum:
        raise ValueError(
            f"Checksum mismatch: {file_path.name}"
        )

    if metadata["file_size_bytes"] != len(raw_bytes):
        raise ValueError(
            f"File size mismatch: {file_path.name}"
        )

    if metadata["filename"] != file_path.name:
        raise ValueError(
            "Cached metadata filename mismatch."
        )

    if metadata["request_parameters"] != parameters:
        raise ValueError(
            "Cached request parameters mismatch."
        )

    if metadata["source_url"] != config["url"]:
        raise ValueError(
            "Cached source URL mismatch."
        )

    payload = json.loads(raw_bytes)

    metrics = validate_payload(
        payload,
        config,
        start_date,
        end_date,
    )

    if metadata["row_count"] != metrics["row_count"]:
        raise ValueError(
            "Cached row count mismatch."
        )

    return metrics


# ============================================================
# 7. BATCH INGESTION
# ============================================================

def ingest_batch(
    start_date: date,
    end_date: date,
    config: dict,
    session: requests.Session,
    force: bool = False,
) -> Path:

    raw_directory = (
        ROOT_DIR / config["raw_directory"]
    )

    raw_directory.mkdir(
        parents=True,
        exist_ok=True,
    )

    filename = (
        f"mid_{start_date:%Y%m%d}"
        f"_{end_date:%Y%m%d}.json"
    )

    file_path = raw_directory / filename

    metadata_path = file_path.with_suffix(
        ".metadata.json"
    )

    parameters = build_request_parameters(
        start_date,
        end_date,
        config["settlement_timezone"],
    )

    if file_path.exists() and not force:

        metrics = validate_cached_batch(
            file_path,
            metadata_path,
            parameters,
            config,
            start_date,
            end_date,
        )

        logger.info(
            "Reusing validated batch %s: %s records",
            filename,
            f"{metrics['row_count']:,}",
        )

        return file_path

    logger.info(
        "Downloading MID batch: %s to %s",
        start_date,
        end_date,
    )

    response = session.get(
        config["url"],
        params=parameters,
        timeout=config["timeout"],
    )

    if not response.ok:

        logger.error(
            "MID API error %s: %s",
            response.status_code,
            response.text[:1000],
        )

    response.raise_for_status()

    raw_bytes = response.content

    payload = json.loads(raw_bytes)

    metrics = validate_payload(
        payload,
        config,
        start_date,
        end_date,
    )

    checksum = hashlib.sha256(
        raw_bytes
    ).hexdigest()

    metadata = {
        "source": config["name"],
        "provider": config["provider"],
        "dataset": config["dataset"],
        "source_url": config["url"],
        "request_parameters": parameters,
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
        "ingested_at_utc": (
            datetime.now(timezone.utc).isoformat()
        ),
        "filename": filename,
        "file_size_bytes": len(raw_bytes),
        "sha256": checksum,
        "response_time_seconds": (
            response.elapsed.total_seconds()
        ),
        **metrics,
    }

    metadata_bytes = json.dumps(
        metadata,
        indent=4,
        allow_nan=False,
    ).encode("utf-8")

    atomic_write(
        file_path,
        raw_bytes,
    )

    atomic_write(
        metadata_path,
        metadata_bytes,
    )

    logger.info(
        "Saved %s: %s records, "
        "record coverage %.4f%%, "
        "active price coverage %.4f%%",
        filename,
        f"{metrics['row_count']:,}",
        metrics["record_completeness_pct"],
        metrics["active_price_coverage_pct"],
    )

    if metrics["missing_provider_records"]:

        logger.warning(
            "Missing provider records: %s",
            metrics["missing_provider_records"],
        )

    if metrics["missing_settlement_periods"]:

        logger.warning(
            "Missing settlement periods: %s",
            metrics["missing_settlement_periods"],
        )

    if metrics["periods_without_active_price"]:

        logger.warning(
            "Settlement periods without active prices: %s",
            metrics["periods_without_active_price"],
        )

    if metrics["repeated_business_keys"]:

        logger.warning(
            "Repeated business keys: %s",
            metrics["repeated_business_keys"],
        )

    if metrics["conflicting_business_keys"]:

        logger.warning(
            "Conflicting business keys: %s",
            metrics["conflicting_business_keys"],
        )

    if metrics["nonzero_price_zero_volume"]:

        logger.warning(
            "Non-zero prices with zero volume: %s",
            metrics["nonzero_price_zero_volume"],
        )

    if metrics["empty_response"]:

        logger.warning(
            "API returned an empty response."
        )

    return file_path


# ============================================================
# 8. HISTORICAL INGESTION CONTROLLER
# ============================================================

def ingest_prices(
    start_date: str,
    end_date: str,
    force: bool = False,
) -> list[Path]:

    config = load_config()["sources"]["prices"]

    batches = list(
        generate_batches(
            start_date,
            end_date,
            config["batch_days"],
        )
    )

    logger.info(
        "Starting MID ingestion: %s to %s",
        start_date,
        end_date,
    )

    logger.info(
        "Total batches: %s",
        len(batches),
    )

    paths: list[Path] = []

    with create_session() as session:

        for index, (start, end) in enumerate(
            batches,
            start=1,
        ):

            logger.info(
                "Processing batch %s/%s",
                index,
                len(batches),
            )

            path = ingest_batch(
                start_date=start,
                end_date=end,
                config=config,
                session=session,
                force=force,
            )

            paths.append(path)

    logger.info(
        "MID ingestion completed: %s batches",
        len(paths),
    )

    return paths


# ============================================================
# 9. COMMAND-LINE INTERFACE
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
            "Ingest Elexon Market Index Data."
        )
    )

    parser.add_argument(
        "--start",
        required=True,
        help="First settlement date (YYYY-MM-DD)",
    )

    parser.add_argument(
        "--end",
        required=True,
        help="Last settlement date (YYYY-MM-DD)",
    )

    parser.add_argument(
        "--force",
        action="store_true",
        help="Download existing batches again.",
    )

    args = parser.parse_args()

    ingest_prices(
        start_date=args.start,
        end_date=args.end,
        force=args.force,
    )


if __name__ == "__main__":
    main()