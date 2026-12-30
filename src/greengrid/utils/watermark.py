import json
import logging
from datetime import datetime, timezone
from pathlib import Path

logger = logging.getLogger(__name__)


def parse_watermark(value: str) -> datetime:
    """Parse a timezone-aware watermark into UTC."""

    parsed = datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )

    if parsed.tzinfo is None:
        raise ValueError(
            "Watermark must contain timezone information."
        )

    return parsed.astimezone(timezone.utc)


def load_watermark(
    state_path: Path,
    initial_watermark: str
) -> datetime:
    """Load the last successful ingestion checkpoint."""

    if not state_path.exists():
        logger.info(
            "No existing watermark. Using initial checkpoint."
        )

        return parse_watermark(initial_watermark)

    state = json.loads(
        state_path.read_text(encoding="utf-8")
    )

    if "watermark" not in state:
        raise ValueError(
            "Watermark state file is missing its checkpoint."
        )

    return parse_watermark(state["watermark"])


def save_watermark(
    state_path: Path,
    watermark: datetime
) -> None:
    """Persist an ingestion checkpoint atomically."""

    if watermark.tzinfo is None:
        raise ValueError(
            "Watermark must contain timezone information."
        )

    watermark = watermark.astimezone(timezone.utc)

    state_path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    temporary_path = state_path.with_suffix(".tmp")

    state = {
        "watermark": watermark.isoformat(),
        "updated_at_utc": datetime.now(
            timezone.utc
        ).isoformat()
    }

    try:
        temporary_path.write_text(
            json.dumps(state, indent=4),
            encoding="utf-8"
        )

        temporary_path.replace(state_path)

        logger.info(
            "Watermark saved: %s",
            watermark.isoformat()
        )

    finally:
        temporary_path.unlink(missing_ok=True)