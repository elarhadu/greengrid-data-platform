import argparse
import hashlib
import json
import logging

from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterator

from greengrid.utils.config import ROOT_DIR, load_config
from greengrid.utils.http import create_session


logger = logging.getLogger(__name__)


def parse_datetime(value: str) -> datetime:
    """Parse an ISO datetime and normalise it to UTC."""

    parsed = datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )

    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)

    return parsed.astimezone(timezone.utc)


def format_datetime(value: datetime) -> str:
    """Format a datetime for the Elexon API."""

    return value.isoformat().replace("+00:00", "Z")


def generate_batches(
    start: datetime,
    end: datetime,
    batch_days: int
) -> Iterator[tuple[datetime, datetime]]:
    """Split a date range into smaller extraction windows."""

    if start >= end:
        raise ValueError("Start date must precede end date.")

    if batch_days <= 0:
        raise ValueError("Batch size must be positive.")

    current = start

    while current < end:

        batch_end = min(
            current + timedelta(days=batch_days),
            end
        )

        yield current, batch_end

        current = batch_end


def validate_payload(
    payload: object,
    required_columns: list[str]
) -> None:
    """Validate the structure of an Elexon API response."""

    if not isinstance(payload, list):
        raise ValueError("Expected a JSON array.")

    required = set(required_columns)

    for index, record in enumerate(payload):

        if not isinstance(record, dict):
            raise ValueError(
                f"Invalid record at index {index}."
            )

        missing = required - set(record)

        if missing:
            raise ValueError(
                f"Record {index} missing columns: "
                f"{sorted(missing)}"
            )

    logger.info("Payload schema validation passed.")


def ingest_batch(
    start: datetime,
    end: datetime,
    config: dict,
    force: bool = False
) -> Path:
    """Download and preserve one Elexon publication window."""

    raw_directory = ROOT_DIR / config["raw_directory"]
    raw_directory.mkdir(parents=True, exist_ok=True)

    start_label = start.strftime("%Y%m%dT%H%M%SZ")
    end_label = end.strftime("%Y%m%dT%H%M%SZ")

    filename = f"agws_{start_label}_{end_label}.json"

    file_path = raw_directory / filename

    metadata_path = file_path.with_suffix(".metadata.json")
    temporary_path = file_path.with_suffix(".tmp")

    download_required = force or not file_path.exists()

    params = {
        "publishDateTimeFrom": format_datetime(start),
        "publishDateTimeTo": format_datetime(end)
    }

    try:

        if download_required:

            logger.info(
                "Downloading batch: %s to %s",
                start,
                end
            )

            with create_session() as session:

                response = session.get(
                    config["url"],
                    params=params,
                    timeout=config["timeout"]
                )

                response.raise_for_status()

                temporary_path.write_bytes(response.content)

            validation_path = temporary_path

        else:

            logger.info(
                "Using existing batch: %s",
                filename
            )

            validation_path = file_path

        payload = json.loads(
            validation_path.read_text(encoding="utf-8")
        )

        validate_payload(
            payload,
            config["required_columns"]
        )

        if not payload:
            logger.warning(
                "No records returned for this batch."
            )

        if download_required:
            temporary_path.replace(file_path)

        checksum = hashlib.sha256(
            file_path.read_bytes()
        ).hexdigest()

        metadata = {
            "source": config["name"],
            "provider": config["provider"],
            "dataset": config["dataset"],
            "source_url": config["url"],
            "request_parameters": params,
            "ingested_at_utc": datetime.now(
                timezone.utc
            ).isoformat(),
            "filename": filename,
            "file_size_bytes": file_path.stat().st_size,
            "row_count": len(payload),
            "sha256": checksum,
            "downloaded_this_run": download_required,
            "schema_validation": "passed",
            "empty_response": not bool(payload)
        }

        metadata_path.write_text(
            json.dumps(metadata, indent=4),
            encoding="utf-8"
        )

        logger.info(
            "Batch ingestion successful: %s records.",
            len(payload)
        )

        return file_path

    except Exception:

        logger.exception("Elexon batch ingestion failed.")
        raise

    finally:

        temporary_path.unlink(missing_ok=True)


def ingest_elexon(
    start_date: str,
    end_date: str,
    force: bool = False
) -> list[Path]:
    """Ingest Elexon data across a publication date range."""

    config = load_config()["sources"]["elexon"]

    start = parse_datetime(start_date)
    end = parse_datetime(end_date)

    files = []

    for batch_start, batch_end in generate_batches(
        start,
        end,
        config["batch_days"]
    ):

        file_path = ingest_batch(
            batch_start,
            batch_end,
            config,
            force=force
        )

        files.append(file_path)

    logger.info(
        "Elexon ingestion completed: %s batches.",
        len(files)
    )

    return files


if __name__ == "__main__":

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s"
    )

    parser = argparse.ArgumentParser(
        description="Ingest Elexon AGWS generation data."
    )

    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    parser.add_argument("--force", action="store_true")

    args = parser.parse_args()

    ingest_elexon(
        start_date=args.start,
        end_date=args.end,
        force=args.force
    )