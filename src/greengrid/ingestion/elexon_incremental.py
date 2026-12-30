import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path

from greengrid.ingestion.elexon import ingest_elexon
from greengrid.utils.config import ROOT_DIR, load_config
from greengrid.utils.watermark import (
    load_watermark,
    save_watermark
)

logger = logging.getLogger(__name__)


def calculate_extraction_window(
    watermark: datetime,
    current_time: datetime,
    overlap_hours: int,
    safety_lag_minutes: int
) -> tuple[datetime, datetime] | None:
    """Calculate the next incremental publication window."""

    if watermark.tzinfo is None:
        raise ValueError("Watermark must be timezone-aware.")

    if current_time.tzinfo is None:
        raise ValueError("Current time must be timezone-aware.")

    if overlap_hours < 0:
        raise ValueError("Overlap cannot be negative.")

    if safety_lag_minutes < 0:
        raise ValueError("Safety lag cannot be negative.")

    watermark = watermark.astimezone(timezone.utc)
    current_time = current_time.astimezone(timezone.utc)

    end = current_time - timedelta(
        minutes=safety_lag_minutes
    )

    # Match the timestamp precision used in raw filenames.
    end = end.replace(microsecond=0)

    if end <= watermark:
        return None

    start = watermark - timedelta(
        hours=overlap_hours
    )

    return start, end


def ingest_incremental(
    current_time: datetime | None = None
) -> list[Path]:
    """Run incremental Elexon ingestion."""

    config = load_config()["sources"]["elexon"]
    incremental_config = config["incremental"]

    state_path = (
        ROOT_DIR / incremental_config["state_file"]
    )

    watermark = load_watermark(
        state_path,
        incremental_config["initial_watermark"]
    )

    if current_time is None:
        current_time = datetime.now(timezone.utc)

    logger.info(
        "Current watermark: %s",
        watermark.isoformat()
    )

    window = calculate_extraction_window(
        watermark=watermark,
        current_time=current_time,
        overlap_hours=incremental_config["overlap_hours"],
        safety_lag_minutes=incremental_config[
            "safety_lag_minutes"
        ]
    )

    if window is None:
        logger.info(
            "No new publication window available."
        )
        return []

    start, end = window

    logger.info(
        "Incremental extraction window: %s to %s",
        start.isoformat(),
        end.isoformat()
    )

    try:

        files = ingest_elexon(
            start_date=start.isoformat(),
            end_date=end.isoformat(),
            force=True
        )

        if not files:
            raise RuntimeError(
                "Ingestion returned no batch files."
            )

        # Advance only after all batches succeed.
        save_watermark(
            state_path,
            end
        )

        logger.info(
            "Incremental ingestion completed: %s batches.",
            len(files)
        )

        return files

    except Exception:

        logger.exception(
            "Incremental ingestion failed. "
            "Checkpoint advancement unsuccessful."
        )

        raise


if __name__ == "__main__":

    logging.basicConfig(
        level=logging.INFO,
        format=(
            "%(asctime)s | "
            "%(levelname)s | "
            "%(message)s"
        )
    )

    ingest_incremental()