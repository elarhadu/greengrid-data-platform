import hashlib
import json
import logging

from copy import deepcopy
from datetime import date, datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from greengrid.ingestion import prices
from greengrid.ingestion import prices_incremental

from greengrid.utils.config import ROOT_DIR, load_config

from greengrid.utils.watermark import (
    load_watermark,
    save_watermark,
)


# ============================================================
# 1. LOGGING AND REPLAY SETTINGS
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format=(
        "%(asctime)s | %(levelname)s | "
        "%(name)s | %(message)s"
    ),
)

INITIAL_WATERMARK = date(2026, 11, 30)

AS_OF_DATE = date(2026, 12, 16)

EXPECTED_ELIGIBLE_DATE = date(2026, 12, 15)

EXPECTED_NEW_WINDOW = [
    "2026-12-01",
    "2026-12-15",
]

EXPECTED_REFRESH_WINDOW = [
    "2026-11-24",
    "2026-11-30",
]

EXPECTED_NEW_PERIODS = 720

EXPECTED_REFRESH_PERIODS = 336

EXPECTED_TOTAL_PERIODS = 1056

EXPECTED_TOTAL_RECORDS = 2112


# ============================================================
# 2. VALIDATION HELPERS
# ============================================================

checks: list[dict[str, str]] = []


def check(
    description: str,
    condition: bool,
) -> None:

    status = "PASS" if condition else "FAIL"

    checks.append({
        "check": description,
        "status": status,
    })

    print(
        f"[{status}] {description}"
    )


def section(title: str) -> None:

    print("\n" + "=" * 80)

    print(title)

    print("=" * 80)


def file_checksum(path: Path) -> str:

    return hashlib.sha256(
        path.read_bytes()
    ).hexdigest()


def snapshot_directory(
    directory: Path,
) -> dict[str, str]:

    if not directory.exists():

        return {}

    return {
        str(path.relative_to(directory)): (
            file_checksum(path)
        )
        for path in sorted(directory.rglob("*"))
        if path.is_file()
    }


def snapshot_file(
    path: Path,
) -> bytes | None:

    if not path.exists():

        return None

    return path.read_bytes()


# ============================================================
# 3. REPLAY EXECUTION
# ============================================================

def main() -> None:

    checks.clear()

    section(
        "GREENGRID ELECTRICITY PRICE INCREMENTAL REPLAY"
    )

    original_config = load_config()

    production_config = original_config[
        "sources"
    ]["prices"]

    production_raw_directory = (
        ROOT_DIR
        / production_config["raw_directory"]
    )

    production_state_path = (
        ROOT_DIR
        / production_config["incremental"]["state_file"]
    )

    production_config_path = (
        ROOT_DIR
        / "config"
        / "settings.yaml"
    )

    # Capture the original production files before replay.

    production_raw_before = snapshot_directory(
        production_raw_directory
    )

    production_state_before = snapshot_file(
        production_state_path
    )

    production_config_before = snapshot_file(
        production_config_path
    )

    print(
        f"Initial watermark: {INITIAL_WATERMARK}"
    )

    print(
        f"Simulated execution date: {AS_OF_DATE}"
    )

    print(
        f"Expected eligible date: "
        f"{EXPECTED_ELIGIBLE_DATE}"
    )

    print(
        f"Production files captured: "
        f"{len(production_raw_before)}"
    )

    with TemporaryDirectory(
        prefix="greengrid_prices_replay_"
    ) as temporary_directory:

        replay_root = Path(
            temporary_directory
        )

        replay_raw_directory = (
            replay_root / "raw"
        )

        replay_state_path = (
            replay_root
            / "state"
            / "prices_watermark.json"
        )

        replay_config = deepcopy(
            original_config
        )

        replay_prices_config = replay_config[
            "sources"
        ]["prices"]

        replay_prices_config["raw_directory"] = str(
            replay_raw_directory
        )

        replay_prices_config["incremental"][
            "state_file"
        ] = str(
            replay_state_path
        )

        replay_prices_config["incremental"][
            "initial_watermark"
        ] = (
            "2026-11-30T00:00:00Z"
        )

        replay_prices_config["incremental"][
            "availability_lag_days"
        ] = 1

        replay_prices_config["incremental"][
            "overlap_days"
        ] = 7

        replay_prices_config["batch_days"] = 31

        section("1. REPLAY ISOLATION")

        print(
            f"Replay directory: {replay_root}"
        )

        print(
            f"Replay raw directory: "
            f"{replay_raw_directory}"
        )

        print(
            f"Replay state file: "
            f"{replay_state_path}"
        )

        check(
            "Replay raw directory differs from production",
            replay_raw_directory.resolve()
            != production_raw_directory.resolve(),
        )

        check(
            "Replay watermark differs from production",
            replay_state_path.resolve()
            != production_state_path.resolve(),
        )

        check(
            "Replay starts with no raw files",
            not replay_raw_directory.exists(),
        )

        check(
            "Replay starts with no existing state file",
            not replay_state_path.exists(),
        )

        # Persist the simulated initial checkpoint.

        save_watermark(
            replay_state_path,
            datetime(
                2026,
                11,
                30,
                tzinfo=timezone.utc,
            ),
        )

        initial_state = load_watermark(
            replay_state_path,
            replay_prices_config["incremental"][
                "initial_watermark"
            ],
        )

        check(
            "Initial replay watermark is correct",
            initial_state.date()
            == INITIAL_WATERMARK,
        )

        initial_state_bytes = (
            replay_state_path.read_bytes()
        )

        # Override configuration in both modules.
        # HTTP requests and ingestion logic remain real.

        with (
            patch.object(
                prices,
                "load_config",
                return_value=replay_config,
            ),
            patch.object(
                prices_incremental,
                "load_config",
                return_value=replay_config,
            ),
        ):

            # ====================================================
            # 4. DRY RUN
            # ====================================================

            section("2. CONTROLLED DRY RUN")

            dry_run_result = (
                prices_incremental.ingest_prices_incremental(
                    as_of_date=AS_OF_DATE,
                    dry_run=True,
                )
            )

            print(
                json.dumps(
                    dry_run_result,
                    indent=4,
                )
            )

            check(
                "Dry run reports correct status",
                dry_run_result["status"]
                == "dry_run",
            )

            check(
                "Dry run calculates correct new window",
                dry_run_result["new_window"]
                == EXPECTED_NEW_WINDOW,
            )

            check(
                "Dry run calculates correct refresh window",
                dry_run_result["refresh_window"]
                == EXPECTED_REFRESH_WINDOW,
            )

            check(
                "Dry run calculates correct eligible date",
                dry_run_result["eligible_date"]
                == EXPECTED_ELIGIBLE_DATE.isoformat(),
            )

            check(
                "Dry run does not advance watermark",
                dry_run_result["watermark_updated"]
                is False,
            )

            check(
                "Dry run preserves state file contents",
                replay_state_path.read_bytes()
                == initial_state_bytes,
            )

            check(
                "Dry run creates no raw files",
                not replay_raw_directory.exists(),
            )

            # ====================================================
            # 5. LIVE INCREMENTAL EXECUTION
            # ====================================================

            section(
                "3. LIVE INCREMENTAL API INGESTION"
            )

            live_result = (
                prices_incremental.ingest_prices_incremental(
                    as_of_date=AS_OF_DATE,
                    dry_run=False,
                )
            )

            print(
                json.dumps(
                    live_result,
                    indent=4,
                )
            )

            check(
                "Live ingestion completed successfully",
                live_result["status"]
                == "completed",
            )

            check(
                "Live ingestion advanced watermark",
                live_result["watermark_updated"]
                is True,
            )

            check(
                "Live ingestion reports correct final watermark",
                live_result["new_watermark"]
                == EXPECTED_ELIGIBLE_DATE.isoformat(),
            )

            new_summary = live_result[
                "new_summary"
            ]

            refresh_summary = live_result[
                "refresh_summary"
            ]

            if new_summary is None:

                raise RuntimeError(
                    "Missing new ingestion summary."
                )

            if refresh_summary is None:

                raise RuntimeError(
                    "Missing refresh ingestion summary."
                )

            check(
                "New ingestion contains one batch",
                new_summary["batch_count"] == 1,
            )

            check(
                "Refresh ingestion contains one batch",
                refresh_summary["batch_count"] == 1,
            )

            check(
                "New window contains 720 expected periods",
                new_summary[
                    "expected_settlement_periods"
                ] == EXPECTED_NEW_PERIODS,
            )

            check(
                "Refresh window contains 336 expected periods",
                refresh_summary[
                    "expected_settlement_periods"
                ] == EXPECTED_REFRESH_PERIODS,
            )

            check(
                "All new settlement periods are represented",
                new_summary[
                    "observed_settlement_periods"
                ] == EXPECTED_NEW_PERIODS,
            )

            check(
                "All refreshed settlement periods are represented",
                refresh_summary[
                    "observed_settlement_periods"
                ] == EXPECTED_REFRESH_PERIODS,
            )

            total_expected_periods = (
                new_summary[
                    "expected_settlement_periods"
                ]
                + refresh_summary[
                    "expected_settlement_periods"
                ]
            )

            total_expected_records = (
                new_summary["expected_records"]
                + refresh_summary["expected_records"]
            )

            total_records = (
                new_summary["row_count"]
                + refresh_summary["row_count"]
            )

            total_unique_keys = (
                new_summary["unique_business_keys"]
                + refresh_summary["unique_business_keys"]
            )

            total_missing_provider_records = (
                new_summary["missing_provider_records"]
                + refresh_summary[
                    "missing_provider_records"
                ]
            )

            total_active_periods = (
                new_summary["active_settlement_periods"]
                + refresh_summary[
                    "active_settlement_periods"
                ]
            )

            check(
                "Combined expected settlement periods are correct",
                total_expected_periods
                == EXPECTED_TOTAL_PERIODS,
            )

            check(
                "Combined expected provider records are correct",
                total_expected_records
                == EXPECTED_TOTAL_RECORDS,
            )

            check(
                "Combined provider record accounting reconciles",
                total_unique_keys
                + total_missing_provider_records
                == total_expected_records,
            )

            check(
                "No repeated provider business keys",
                total_records == total_unique_keys,
            )

            # ====================================================
            # 6. RAW FILE AND METADATA VALIDATION
            # ====================================================

            section("4. RAW FILE INTEGRITY")

            raw_files = sorted(
                path
                for path in replay_raw_directory.glob(
                    "mid_*.json"
                )
                if not path.name.endswith(
                    ".metadata.json"
                )
            )

            metadata_files = sorted(
                replay_raw_directory.glob(
                    "mid_*.metadata.json"
                )
            )

            expected_filenames = {
                "mid_20261201_20261215.json",
                "mid_20261124_20261130.json",
            }

            check(
                "Exactly two raw batch files exist",
                len(raw_files) == 2,
            )

            check(
                "Exactly two metadata files exist",
                len(metadata_files) == 2,
            )

            check(
                "Raw filenames match planned windows",
                {
                    path.name
                    for path in raw_files
                } == expected_filenames,
            )

            verified_records = 0

            for raw_path in raw_files:

                metadata_path = (
                    raw_path.with_suffix(
                        ".metadata.json"
                    )
                )

                metadata = json.loads(
                    metadata_path.read_text(
                        encoding="utf-8"
                    )
                )

                payload = json.loads(
                    raw_path.read_bytes()
                )

                print(
                    f"\nBatch: {raw_path.name}"
                )

                print(
                    f"Records: {len(payload):,}"
                )

                print(
                    f"SHA-256: "
                    f"{metadata['sha256']}"
                )

                check(
                    f"{raw_path.name}: checksum matches",
                    file_checksum(raw_path)
                    == metadata["sha256"],
                )

                check(
                    f"{raw_path.name}: file size matches",
                    raw_path.stat().st_size
                    == metadata["file_size_bytes"],
                )

                check(
                    f"{raw_path.name}: row count matches",
                    len(payload)
                    == metadata["row_count"],
                )

                check(
                    f"{raw_path.name}: no missing periods",
                    metadata[
                        "missing_settlement_periods"
                    ] == 0,
                )

                check(
                    f"{raw_path.name}: no conflicting keys",
                    metadata[
                        "conflicting_business_keys"
                    ] == 0,
                )

                check(
                    f"{raw_path.name}: validation passed",
                    all(
                        metadata[field] == "passed"
                        for field in [
                            "schema_validation",
                            "timestamp_validation",
                            "numeric_validation",
                        ]
                    ),
                )

                verified_records += len(payload)

            check(
                "Verified raw records reconcile with controller",
                verified_records == total_records,
            )

            # ====================================================
            # 7. WATERMARK PERSISTENCE
            # ====================================================

            section("5. WATERMARK PERSISTENCE")

            persisted_watermark = load_watermark(
                replay_state_path,
                replay_prices_config["incremental"][
                    "initial_watermark"
                ],
            )

            expected_watermark = datetime(
                2026,
                12,
                15,
                tzinfo=timezone.utc,
            )

            print(
                replay_state_path.read_text(
                    encoding="utf-8"
                )
            )

            check(
                "Persisted watermark equals eligible date",
                persisted_watermark
                == expected_watermark,
            )

            check(
                "Persisted watermark advanced from initial state",
                persisted_watermark
                > initial_state,
            )

            check(
                "Watermark file was updated",
                replay_state_path.read_bytes()
                != initial_state_bytes,
            )

            # ====================================================
            # 8. REPEAT RUN AND IDEMPOTENCY
            # ====================================================

            section("6. REPEAT RUN AND IDEMPOTENCY")

            raw_before_repeat = snapshot_directory(
                replay_raw_directory
            )

            state_before_repeat = (
                replay_state_path.read_bytes()
            )

            # Fail immediately if a no-op run attempts ingestion.

            with patch.object(
                prices_incremental,
                "ingest_prices",
                side_effect=AssertionError(
                    "Unexpected ingestion during no-op run."
                ),
            ) as repeat_ingestion:

                repeat_result = (
                    prices_incremental.ingest_prices_incremental(
                        as_of_date=AS_OF_DATE,
                        dry_run=False,
                    )
                )

                check(
                    "Repeat run does not invoke ingestion",
                    repeat_ingestion.call_count == 0,
                )

            print(
                json.dumps(
                    repeat_result,
                    indent=4,
                )
            )

            check(
                "Repeat run reports no-op status",
                repeat_result["status"] == "no_op",
            )

            check(
                "Repeat run does not advance watermark",
                repeat_result["watermark_updated"]
                is False,
            )

            check(
                "Repeat run loads persisted watermark",
                repeat_result["previous_watermark"]
                == EXPECTED_ELIGIBLE_DATE.isoformat(),
            )

            check(
                "Repeat run plans no new ingestion window",
                repeat_result["new_window"] is None,
            )

            check(
                "Repeat run plans no refresh window",
                repeat_result["refresh_window"] is None,
            )

            check(
                "Repeat run preserves all raw and metadata files",
                snapshot_directory(
                    replay_raw_directory
                ) == raw_before_repeat,
            )

            check(
                "Repeat run preserves watermark file contents",
                replay_state_path.read_bytes()
                == state_before_repeat,
            )

        # ========================================================
        # 9. REPLAY METRICS
        # ========================================================

        section("7. REPLAY DATA QUALITY SUMMARY")

        record_completeness = (
            total_unique_keys
            / total_expected_records
            * 100
        )

        active_price_coverage = (
            total_active_periods
            / total_expected_periods
            * 100
        )

        summary = {
            "new_batches": new_summary["batch_count"],
            "refresh_batches": (
                refresh_summary["batch_count"]
            ),
            "expected_provider_records": (
                total_expected_records
            ),
            "actual_provider_records": total_records,
            "missing_provider_records": (
                total_missing_provider_records
            ),
            "expected_settlement_periods": (
                total_expected_periods
            ),
            "active_settlement_periods": (
                total_active_periods
            ),
            "periods_without_active_prices": (
                total_expected_periods
                - total_active_periods
            ),
            "record_completeness_pct": (
                round(record_completeness, 6)
            ),
            "active_price_coverage_pct": (
                round(active_price_coverage, 6)
            ),
            "initial_watermark": (
                INITIAL_WATERMARK.isoformat()
            ),
            "final_watermark": (
                persisted_watermark.isoformat()
            ),
        }

        print(
            json.dumps(
                summary,
                indent=4,
            )
        )

    # Temporary replay files are removed automatically.

    # ============================================================
    # 10. PRODUCTION SAFETY VALIDATION
    # ============================================================

    section("8. PRODUCTION DATA SAFETY")

    check(
        "Temporary replay directory was removed",
        not replay_root.exists(),
    )

    check(
        "Production raw and metadata files remain unchanged",
        snapshot_directory(
            production_raw_directory
        ) == production_raw_before,
    )

    check(
        "Production watermark remains unchanged",
        snapshot_file(
            production_state_path
        ) == production_state_before,
    )

    check(
        "Production settings.yaml remains unchanged",
        snapshot_file(
            production_config_path
        ) == production_config_before,
    )

    # ============================================================
    # 11. FINAL VALIDATION REPORT
    # ============================================================

    section("9. FINAL VALIDATION REPORT")

    passed = sum(
        item["status"] == "PASS"
        for item in checks
    )

    failed = sum(
        item["status"] == "FAIL"
        for item in checks
    )

    print(
        f"Total checks: {len(checks)}"
    )

    print(
        f"Passed: {passed}"
    )

    print(
        f"Failed: {failed}"
    )

    print(
        f"Success rate: "
        f"{passed / len(checks) * 100:.2f}%"
    )

    if failed:

        print("\nFailed checks:")

        for item in checks:

            if item["status"] == "FAIL":

                print(
                    f" - {item['check']}"
                )

        raise RuntimeError(
            "Controlled incremental replay failed."
        )

    print(
        "\nCONTROLLED INCREMENTAL REPLAY PASSED"
    )

    print(
        "Production data and configuration "
        "remain unchanged."
    )


if __name__ == "__main__":

    main()