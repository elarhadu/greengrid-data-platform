import hashlib
import json

import pandas as pd

from greengrid.utils.config import ROOT_DIR, load_config


config = load_config()["sources"]["elexon"]

raw_directory = ROOT_DIR / config["raw_directory"]

EXPECTED_START = pd.Timestamp(
    "2024-12-31T00:00:00Z"
)

EXPECTED_END = pd.Timestamp(
    config["incremental"]["initial_watermark"]
)

intervals = []
total_records = 0
verified_files = 0

print("\n--- RAW FILE INTEGRITY ---")

for metadata_path in sorted(
    raw_directory.glob("agws_*.metadata.json")
):

    metadata = json.loads(
        metadata_path.read_text(encoding="utf-8")
    )

    params = metadata["request_parameters"]

    start = pd.Timestamp(
        params["publishDateTimeFrom"]
    )

    end = pd.Timestamp(
        params["publishDateTimeTo"]
    )

    if start >= end:
        raise ValueError(
            f"Invalid publication window: {metadata_path.name}"
        )

    file_path = raw_directory / metadata["filename"]

    content = file_path.read_bytes()

    checksum = hashlib.sha256(content).hexdigest()

    if checksum != metadata["sha256"]:
        raise ValueError(
            f"Checksum mismatch: {file_path.name}"
        )

    payload = json.loads(content)

    if len(payload) != metadata["row_count"]:
        raise ValueError(
            f"Row count mismatch: {file_path.name}"
        )

    intervals.append({
        "start": start,
        "end": end,
        "filename": file_path.name,
        "records": len(payload)
    })

    verified_files += 1
    total_records += len(payload)

if not intervals:
    raise ValueError("No ingestion batches found.")

print("Verified batch files:", verified_files)
print("Total raw records:", total_records)


# Validate continuous publication coverage.

print("\n--- PUBLICATION WINDOW CONTINUITY ---")

intervals.sort(
    key=lambda item: (item["start"], item["end"])
)

coverage_start = intervals[0]["start"]
coverage_end = intervals[0]["end"]

gaps = []
overlaps = []

for interval in intervals[1:]:

    start = interval["start"]
    end = interval["end"]

    if start > coverage_end:

        gaps.append({
            "gap_start": coverage_end,
            "gap_end": start,
            "duration_hours": (
                start - coverage_end
            ).total_seconds() / 3600
        })

    elif start < coverage_end:

        overlaps.append({
            "filename": interval["filename"],
            "overlap_hours": (
                min(end, coverage_end) - start
            ).total_seconds() / 3600
        })

    coverage_end = max(coverage_end, end)

print("Earliest publication boundary:", coverage_start)
print("Latest publication boundary:", coverage_end)

print("Publication window gaps:", len(gaps))
print("Overlapping windows:", len(overlaps))

if gaps:

    print("\nDetected publication gaps:")

    print(
        pd.DataFrame(gaps).to_string(index=False)
    )

if overlaps:

    print("\nDetected publication overlaps:")

    print(
        pd.DataFrame(overlaps).to_string(index=False)
    )


# Validate initial watermark coverage.

print("\n--- INITIAL WATERMARK VALIDATION ---")

print("Required coverage start:", EXPECTED_START)
print("Initial watermark:", EXPECTED_END)

historical_gaps = [
    gap for gap in gaps
    if gap["gap_start"] < EXPECTED_END
    and gap["gap_end"] > EXPECTED_START
]

coverage_valid = (
    coverage_start <= EXPECTED_START
    and coverage_end >= EXPECTED_END
    and not historical_gaps
)

if not coverage_valid:

    raise ValueError(
        "Historical publication coverage is incomplete."
    )

print("Historical publication coverage: PASSED")


# Validate current persisted watermark.

print("\n--- CURRENT WATERMARK VALIDATION ---")

state_path = (
    ROOT_DIR / config["incremental"]["state_file"]
)

if state_path.exists():

    state = json.loads(
        state_path.read_text(encoding="utf-8")
    )

    current_watermark = pd.Timestamp(
        state["watermark"]
    )

    print("Persisted watermark:", current_watermark)

    relevant_gaps = [
        gap for gap in gaps
        if gap["gap_start"] < current_watermark
        and gap["gap_end"] > EXPECTED_START
    ]

    if (
        current_watermark < EXPECTED_END
        or current_watermark > coverage_end
        or relevant_gaps
    ):

        raise ValueError(
            "Persisted watermark is inconsistent "
            "with available raw data."
        )

    print("Persisted watermark validation: PASSED")

else:

    print("No persisted watermark found.")

print("\n--- COVERAGE VALIDATION COMPLETE ---")