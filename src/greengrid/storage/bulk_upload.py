
"""Bulk transfer validated GreenGrid datasets to Unity Catalog."""

import argparse
import logging
import shutil
import tempfile
import time

from datetime import datetime, timezone
from pathlib import Path

from greengrid.utils.config import ROOT_DIR
from greengrid.storage.volume_upload import (
    DEFAULT_PROFILE,
    DEFAULT_VOLUME,
    UploadFile,
    calculate_sha256,
    discover_upload_files,
    remote_path,
    run_cli,
    write_manifest,
)


LOGGER = logging.getLogger(__name__)

SOURCES = (
    "repd",
    "elexon",
    "weather",
    "prices",
    "weather_reference",
)

DEFAULT_CONCURRENCY = 8


def select_entries(
    entries: list[UploadFile],
    source: str = "all",
) -> list[UploadFile]:
    """Select all datasets or a single source."""

    if source == "all":
        return list(entries)

    if source not in SOURCES:
        raise ValueError(f"Unsupported source: {source}")

    selected = [
        entry
        for entry in entries
        if entry.source == source
    ]

    if not selected:
        raise ValueError(
            f"No upload files found for {source}"
        )

    return selected


def validate_concurrency(concurrency: int) -> None:
    """Limit parallel copy operations."""

    if (
        isinstance(concurrency, bool)
        or not isinstance(concurrency, int)
        or not 1 <= concurrency <= 16
    ):
        raise ValueError(
            "Concurrency must be an integer between 1 and 16"
        )


def stage_files(
    entries: list[UploadFile],
    staging_directory: Path,
) -> list[Path]:
    """Copy validated files into an isolated staging directory."""

    staged_paths: list[Path] = []
    destinations: set[Path] = set()

    for entry in entries:
        relative_path = Path(entry.relative_path)

        if (
            relative_path.is_absolute()
            or ".." in relative_path.parts
            or len(relative_path.parts) != 2
            or relative_path.parts[0] != entry.source
            or entry.source not in SOURCES
        ):
            raise ValueError(
                f"Invalid relative path: {entry.relative_path}"
            )

        destination = staging_directory / relative_path

        if destination in destinations:
            raise ValueError(
                f"Duplicate staging destination: {destination}"
            )

        destinations.add(destination)

        destination.parent.mkdir(
            parents=True,
            exist_ok=True,
        )

        if destination.exists():
            raise FileExistsError(destination)

        shutil.copy2(
            entry.local_path,
            destination,
        )

        if destination.stat().st_size != entry.size_bytes:
            raise ValueError(
                f"Staged file size mismatch: "
                f"{entry.relative_path}"
            )

        if calculate_sha256(destination) != entry.sha256:
            raise ValueError(
                f"Staged checksum mismatch: "
                f"{entry.relative_path}"
            )

        staged_paths.append(destination)

    return staged_paths


def upload_source_directory(
    staging_directory: Path,
    source: str,
    volume: str,
    profile: str,
    concurrency: int,
) -> None:
    """Upload a source directory using recursive CLI copying."""

    validate_concurrency(concurrency)

    if source not in SOURCES:
        raise ValueError(f"Unsupported source: {source}")

    local_directory = staging_directory / source

    if not local_directory.is_dir():
        raise FileNotFoundError(local_directory)

    destination = remote_path(volume, source)

    run_cli(
        [
            "fs",
            "mkdir",
            destination,
        ],
        profile,
    )

    run_cli(
        [
            "fs",
            "cp",
            str(local_directory),
            destination,
            "--recursive",
            "--concurrency",
            str(concurrency),
        ],
        profile,
    )


def bulk_upload(
    entries: list[UploadFile],
    volume: str = DEFAULT_VOLUME,
    profile: str = DEFAULT_PROFILE,
    concurrency: int = DEFAULT_CONCURRENCY,
    manifest_path: Path | None = None,
    dry_run: bool = False,
) -> dict[str, str]:
    """Stage and transfer production files by source."""

    validate_concurrency(concurrency)

    if not entries:
        raise ValueError("Upload inventory is empty")

    remote_path(volume)

    results = {
        entry.relative_path: "pending"
        for entry in entries
    }

    if len(results) != len(entries):
        raise ValueError("Duplicate destination paths")

    if dry_run:
        return {
            entry.relative_path: "planned"
            for entry in entries
        }

    if manifest_path is None:
        run_id = datetime.now(timezone.utc).strftime(
            "%Y%m%dT%H%M%S%fZ"
        )

        manifest_path = (
            ROOT_DIR
            / "data"
            / "state"
            / "bulk_upload"
            / f"manifest_{run_id}.json"
        )

    sources = sorted(
        {entry.source for entry in entries}
    )

    write_manifest(
        entries,
        manifest_path,
        volume,
        results,
    )

    with tempfile.TemporaryDirectory(
        prefix="greengrid_bulk_"
    ) as temporary_directory:

        staging_directory = Path(temporary_directory)

        LOGGER.info(
            "Staging %s validated files",
            len(entries),
        )

        stage_files(
            entries,
            staging_directory,
        )

        for source in sources:
            source_entries = [
                entry
                for entry in entries
                if entry.source == source
            ]

            LOGGER.info(
                "Uploading %s: %s files",
                source,
                len(source_entries),
            )

            started_at = time.perf_counter()

            try:
                upload_source_directory(
                    staging_directory=staging_directory,
                    source=source,
                    volume=volume,
                    profile=profile,
                    concurrency=concurrency,
                )

                status = "uploaded_unverified"

            except Exception as error:
                LOGGER.error(
                    "Source transfer failed: %s: %s",
                    source,
                    error,
                )

                # Recursive transfers may partially succeed.
                # Remote reconciliation must determine which
                # individual files actually arrived.
                status = "transfer_uncertain"

            for entry in source_entries:
                results[entry.relative_path] = status

            write_manifest(
                entries,
                manifest_path,
                volume,
                results,
            )

            LOGGER.info(
                "%s finished in %.2f seconds",
                source,
                time.perf_counter() - started_at,
            )

    # Store the expected inventory in a separate remote
    # directory for independent Databricks verification.

    manifest_directory = remote_path(
        volume,
        "_manifests",
    )

    run_cli(
        [
            "fs",
            "mkdir",
            manifest_directory,
        ],
        profile,
    )

    manifest_destination = remote_path(
        volume,
        f"_manifests/{manifest_path.name}",
    )

    run_cli(
        [
            "fs",
            "cp",
            str(manifest_path),
            manifest_destination,
        ],
        profile,
    )

    LOGGER.info(
        "Local manifest: %s",
        manifest_path,
    )

    LOGGER.info(
        "Remote manifest: %s",
        manifest_destination,
    )

    return results


def main() -> None:
    """Command-line entry point."""

    parser = argparse.ArgumentParser(
        description=(
            "Bulk upload GreenGrid datasets to Unity Catalog"
        )
    )

    parser.add_argument(
        "--source",
        choices=("all", *SOURCES),
        default="all",
    )

    parser.add_argument(
        "--profile",
        default=DEFAULT_PROFILE,
    )

    parser.add_argument(
        "--volume",
        default=DEFAULT_VOLUME,
    )

    parser.add_argument(
        "--concurrency",
        type=int,
        default=DEFAULT_CONCURRENCY,
    )

    parser.add_argument(
        "--dry-run",
        action="store_true",
    )

    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s: %(message)s",
    )

    started_at = time.perf_counter()

    entries = select_entries(
        discover_upload_files(),
        args.source,
    )

    print("\nGreenGrid bulk upload inventory")
    print("=" * 55)

    for source in sorted(
        {entry.source for entry in entries}
    ):
        source_entries = [
            entry
            for entry in entries
            if entry.source == source
        ]

        total_bytes = sum(
            entry.size_bytes
            for entry in source_entries
        )

        print(
            f"{source:20} "
            f"{len(source_entries):5} files "
            f"{total_bytes / 1024**2:8.2f} MiB"
        )

    print("-" * 55)
    print(f"Total files: {len(entries)}")
    print(f"Destination: {args.volume}")
    print(f"Concurrency: {args.concurrency}")

    if args.dry_run:
        print(
            "\nDRY RUN: No staging or remote writes."
        )

    results = bulk_upload(
        entries=entries,
        volume=args.volume,
        profile=args.profile,
        concurrency=args.concurrency,
        dry_run=args.dry_run,
    )

    print("\nBulk transfer summary")

    for status in sorted(set(results.values())):
        count = sum(
            value == status
            for value in results.values()
        )

        print(f"{status}: {count}")

    print(
        f"Elapsed time: "
        f"{time.perf_counter() - started_at:.2f} seconds"
    )

    if not args.dry_run:
        print(
            "\nRemote checksum reconciliation is required "
            "before the transfer can be marked complete."
        )

    if "transfer_uncertain" in results.values():
        raise SystemExit(1)


if __name__ == "__main__":
    main()
