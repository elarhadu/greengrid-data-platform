import hashlib
import json
import logging
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from greengrid.utils.config import ROOT_DIR, load_config


logger = logging.getLogger(__name__)


def create_session() -> requests.Session:
    """Create an HTTP session with automatic retries."""

    retry = Retry(
        total=3,
        backoff_factor=2,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
        respect_retry_after_header=True
    )

    session = requests.Session()

    session.mount(
        "https://",
        HTTPAdapter(max_retries=retry)
    )

    return session


def validate_schema(
    df: pd.DataFrame,
    required_columns: list[str]
) -> None:
    """Validate the minimum expected source schema."""

    missing_columns = set(required_columns) - set(df.columns)

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {sorted(missing_columns)}"
        )

    if df.empty:
        raise ValueError("REPD dataset contains no records.")

    logger.info("Schema validation passed.")


def ingest_repd(force: bool = False) -> Path:
    """Download, validate and preserve the REPD source dataset."""

    config = load_config()["sources"]["repd"]

    raw_directory = ROOT_DIR / config["raw_directory"]
    raw_directory.mkdir(parents=True, exist_ok=True)

    file_path = raw_directory / config["filename"]

    metadata_path = file_path.with_suffix(".metadata.json")
    temporary_path = file_path.with_suffix(".tmp")

    download_required = force or not file_path.exists()

    try:
        if download_required:
            logger.info("Downloading REPD dataset.")

            with create_session() as session:
                with session.get(
                    config["url"],
                    timeout=config["timeout"],
                    stream=True
                ) as response:

                    response.raise_for_status()

                    with temporary_path.open("wb") as file:
                        for chunk in response.iter_content(
                            chunk_size=8192
                        ):
                            if chunk:
                                file.write(chunk)

            validation_path = temporary_path

        else:
            logger.info("Using existing REPD source file.")
            validation_path = file_path

        df = pd.read_csv(
            validation_path,
            encoding=config["encoding"],
            low_memory=False
        )

        validate_schema(
            df,
            config["required_columns"]
        )

        if download_required:
            temporary_path.replace(file_path)

        checksum = hashlib.sha256(
            file_path.read_bytes()
        ).hexdigest()

        metadata = {
            "source": config["name"],
            "provider": config["provider"],
            "source_url": config["url"],
            "publication": config["publication"],
            "licence": config["licence"],
            "encoding": config["encoding"],
            "ingested_at_utc": datetime.now(
                timezone.utc
            ).isoformat(),
            "filename": file_path.name,
            "file_size_bytes": file_path.stat().st_size,
            "row_count": len(df),
            "column_count": len(df.columns),
            "sha256": checksum,
            "downloaded_this_run": download_required,
            "schema_validation": "passed"
        }

        metadata_path.write_text(
            json.dumps(metadata, indent=4),
            encoding="utf-8"
        )

        logger.info(
            "Ingestion successful: %s records, %s columns.",
            len(df),
            len(df.columns)
        )

        return file_path

    except Exception:
        logger.exception("REPD ingestion failed.")
        raise

    finally:
        temporary_path.unlink(missing_ok=True)


if __name__ == "__main__":

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s"
    )

    ingest_repd()