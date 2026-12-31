"""Transfer validated GreenGrid source files to Unity Catalog."""

import argparse
import hashlib
import json
import logging
import re
import subprocess
import tempfile

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path

from greengrid.utils.config import ROOT_DIR


LOGGER = logging.getLogger(__name__)

DEFAULT_VOLUME = "/Volumes/greengrid/raw/source_files"
DEFAULT_PROFILE = "greengrid"

SOURCE_PATTERNS = {
    "repd": r"repd_[a-z]+_\d{4}\.csv",
    "elexon": r"agws_\d{8}T\d{6}Z_\d{8}T\d{6}Z\.json",
    "weather": (
        r"weather_(?:SOL|WON|WOF)-\d{3}_"
        r"\d{8}_\d{8}_[a-f0-9]{16}\.json"
    ),
    "prices": r"mid_\d{8}_\d{8}\.json",
}

WEATHER_REFERENCE_FILES = (
    "weather_locations.csv",
    "project_cluster_mapping.csv",
    "weather_candidates.csv",
)


@dataclass(frozen=True)
class UploadFile:
    source: str
    local_path: Path
    relative_path: str
    size_bytes: int
    sha256: str


def calculate_sha256(path: Path) -> str:
    """Calculate a file checksum without loading it all into memory."""

    digest = hashlib.sha256()

    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)

    return digest.hexdigest()


def build_upload_file(
    path: Path,
    source: str,
) -> UploadFile:
    """Build a manifest entry for a local file."""

    return UploadFile(
        source=source,
        local_path=path,
        relative_path=f"{source}/{path.name}",
        size_bytes=path.stat().st_size,
        sha256=calculate_sha256(path),
    )


def validate_metadata(
    data_path: Path,
    metadata_path: Path,
) -> None:
    """Validate a raw file against its ingestion metadata."""

    if not metadata_path.is_file():
        raise FileNotFoundError(
            f"Missing metadata: {metadata_path}"
        )

    metadata = json.loads(
        metadata_path.read_text(encoding="utf-8")
    )

    expected_checksum = metadata.get("sha256")

    if not isinstance(expected_checksum, str):
        raise ValueError(
            f"Missing SHA-256 checksum: {metadata_path}"
        )

    actual_checksum = calculate_sha256(data_path)

    if actual_checksum != expected_checksum:
        raise ValueError(
            f"Checksum mismatch: {data_path}"
        )

    expected_size = metadata.get("file_size_bytes")

    if (
        expected_size is not None
        and expected_size != data_path.stat().st_size
    ):
        raise ValueError(
            f"File size mismatch: {data_path}"
        )


def discover_upload_files(
    root_dir: Path = ROOT_DIR,
) -> list[UploadFile]:
    """Discover production data and associated metadata."""

    entries: list[UploadFile] = []

    for source, pattern in SOURCE_PATTERNS.items():
        directory = root_dir / "data" / "raw" / source

        if not directory.is_dir():
            raise FileNotFoundError(directory)

        matched_files = sorted(
            path
            for path in directory.iterdir()
            if path.is_file()
            and re.fullmatch(pattern, path.name)
        )

        if not matched_files:
            raise ValueError(
                f"No production files found for {source}"
            )

        expected_metadata = set()

        for data_path in matched_files:
            metadata_path = data_path.with_suffix(
                ".metadata.json"
            )

            validate_metadata(
                data_path,
                metadata_path,
            )

            expected_metadata.add(metadata_path.name)

            entries.append(
                build_upload_file(data_path, source)
            )

            entries.append(
                build_upload_file(metadata_path, source)
            )

        actual_metadata = {
            path.name
            for path in directory.glob("*.metadata.json")
            if path.is_file()
        }

        orphaned_metadata = (
            actual_metadata - expected_metadata
        )

        if orphaned_metadata:
            raise ValueError(
                f"Unexpected metadata in {source}: "
                f"{sorted(orphaned_metadata)}"
            )

    reference_directory = (
        root_dir / "data" / "processed" / "weather"
    )

    for filename in WEATHER_REFERENCE_FILES:
        path = reference_directory / filename

        if not path.is_file():
            raise FileNotFoundError(path)

        entries.append(
            build_upload_file(
                path,
                "weather_reference",
            )
        )

    relative_paths = [
        entry.relative_path for entry in entries
    ]

    if len(relative_paths) != len(set(relative_paths)):
        raise ValueError("Duplicate destination paths")

    return entries


def run_cli(
    arguments: list[str],
    profile: str = DEFAULT_PROFILE,
) -> str:
    """Execute a Databricks CLI command."""

    command = [
        "databricks",
        *arguments,
        "--profile",
        profile,
    ]

    result = subprocess.run(
        command,
        capture_output=True,
        text=True,
        check=False,
        timeout=300,
    )

    if result.returncode != 0:
        raise RuntimeError(
            f"Databricks command failed: "
            f"{result.stderr.strip() or result.stdout.strip()}"
        )

    return result.stdout


def remote_path(
    volume: str,
    relative_path: str = "",
) -> str:
    """Construct a Databricks volume URI."""

    if not volume.startswith("/Volumes/"):
        raise ValueError(
            "Expected a Unity Catalog volume path"
        )

    return (
        f"dbfs:{volume.rstrip('/')}/"
        f"{relative_path.lstrip('/')}"
    )


def verify_file(
    entry: UploadFile,
    volume: str,
    profile: str,
) -> None:
    """Download a remote file and verify its integrity."""

    with tempfile.TemporaryDirectory() as directory:
        downloaded = (
            Path(directory) / entry.local_path.name
        )

        run_cli(
            [
                "fs",
                "cp",
                remote_path(
                    volume,
                    entry.relative_path,
                ),
                str(downloaded),
            ],
            profile,
        )

        if downloaded.stat().st_size != entry.size_bytes:
            raise ValueError(
                f"Remote size mismatch: "
                f"{entry.relative_path}"
            )

        if calculate_sha256(downloaded) != entry.sha256:
            raise ValueError(
                f"Remote checksum mismatch: "
                f"{entry.relative_path}"
            )


def write_manifest(
    entries: list[UploadFile],
    destination: Path,
    volume: str,
    results: dict[str, str],
) -> None:
    """Persist upload results for auditing and reconciliation."""

    destination.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    records = []

    for entry in entries:
        record = asdict(entry)

        # Avoid exposing absolute local machine paths.
        record.pop("local_path")

        record["status"] = results.get(
            entry.relative_path,
            "pending",
        )

        records.append(record)

    manifest = {
        "created_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
        "destination_volume": volume,
        "file_count": len(entries),
        "total_bytes": sum(
            entry.size_bytes for entry in entries
        ),
        "files": records,
    }

    temporary_path = destination.with_suffix(".tmp")

    try:
        temporary_path.write_text(
            json.dumps(manifest, indent=2),
            encoding="utf-8",
        )

        temporary_path.replace(destination)

    finally:
        temporary_path.unlink(missing_ok=True)


def upload_files(
    entries: list[UploadFile],
    volume: str = DEFAULT_VOLUME,
    profile: str = DEFAULT_PROFILE,
    manifest_path: Path | None = None,
    dry_run: bool = False,
) -> dict[str, str]:
    """Upload files without overwriting existing remote data."""

    results: dict[str, str] = {}

    if manifest_path is None:
        manifest_path = (
            ROOT_DIR
            / "data"
            / "state"
            / "volume_upload_manifest.json"
        )

    if dry_run:
        return {
            entry.relative_path: "planned"
            for entry in entries
        }

    sources = sorted(
        {entry.source for entry in entries}
    )

    for source in sources:
        run_cli(
            [
                "fs",
                "mkdir",
                remote_path(volume, source),
            ],
            profile,
        )

    for index, entry in enumerate(entries, start=1):
        LOGGER.info(
            "[%s/%s] %s",
            index,
            len(entries),
            entry.relative_path,
        )

        try:
            if (
                calculate_sha256(entry.local_path)
                != entry.sha256
            ):
                raise ValueError(
                    "Local file changed after discovery"
                )

            try:
                run_cli(
                    [
                        "fs",
                        "cp",
                        str(entry.local_path),
                        remote_path(
                            volume,
                            entry.relative_path,
                        ),
                    ],
                    profile,
                )

                status = "uploaded_verified"

            except RuntimeError:
                # The destination may already exist.
                # Only accept it if verification succeeds.
                status = "existing_verified"

            verify_file(
                entry,
                volume,
                profile,
            )

            results[entry.relative_path] = status

        except Exception as error:
            LOGGER.error(
                "Failed: %s: %s",
                entry.relative_path,
                error,
            )

            results[entry.relative_path] = "failed"

        finally:
            write_manifest(
                entries,
                manifest_path,
                volume,
                results,
            )

    return results


def main() -> None:
    """Command-line entry point."""

    parser = argparse.ArgumentParser(
        description=(
            "Upload GreenGrid data to Unity Catalog"
        )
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
        "--dry-run",
        action="store_true",
    )

    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(levelname)s: %(message)s",
    )

    entries = discover_upload_files()

    print("\nGreenGrid upload inventory")
    print("=" * 45)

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

    print("-" * 45)
    print(f"Total files: {len(entries)}")
    print(f"Destination: {args.volume}")

    if args.dry_run:
        print(
            "\nDRY RUN: No files will be uploaded."
        )

    results = upload_files(
        entries=entries,
        volume=args.volume,
        profile=args.profile,
        dry_run=args.dry_run,
    )

    print("\nTransfer summary")

    for status in sorted(set(results.values())):
        count = sum(
            value == status
            for value in results.values()
        )

        print(f"{status}: {count}")

    if "failed" in results.values():
        raise SystemExit(1)


if __name__ == "__main__":
    main()