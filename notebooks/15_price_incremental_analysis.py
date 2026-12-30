import hashlib
import json
import logging
import re

from copy import deepcopy
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import pandas as pd

from greengrid.ingestion import prices
from greengrid.ingestion import prices_incremental

from greengrid.ingestion.prices import (
    build_request_parameters,
    build_settlement_calendar,
    validate_cached_batch,
)

from greengrid.utils.config import ROOT_DIR, load_config


# ============================================================
# 1. CONFIGURATION
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format=(
        "%(asctime)s | %(levelname)s | "
        "%(name)s | %(message)s"
    ),
)

BUSINESS_KEY = [
    "settlementDate",
    "settlementPeriod",
    "dataProvider",
]

PERIOD_KEY = [
    "settlementDate",
    "settlementPeriod",
]

VALUE_COLUMNS = [
    "price",
    "volume",
]

HISTORICAL_START = date(2025, 1, 1)

HISTORICAL_END = date(2026, 12, 29)

REPLAY_START = date(2026, 11, 24)

REPLAY_END = date(2026, 12, 15)

REPLAY_AS_OF = date(2026, 12, 16)

BATCH_PATTERN = re.compile(
    r"mid_(\d{8})_(\d{8})\.json"
)

checks: list[dict[str, str]] = []


# ============================================================
# 2. VALIDATION HELPERS
# ============================================================

def section(title: str) -> None:

    print("\n" + "=" * 80)

    print(title)

    print("=" * 80)


def check(
    description: str,
    condition: bool,
) -> None:

    status = "PASS" if condition else "FAIL"

    checks.append({
        "check": description,
        "status": status,
    })

    print(f"[{status}] {description}")


def checksum(path: Path) -> str:

    return hashlib.sha256(
        path.read_bytes()
    ).hexdigest()


def snapshot_directory(
    directory: Path,
) -> dict[str, str]:

    if not directory.exists():

        return {}

    return {
        str(path.relative_to(directory)): checksum(path)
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
# 3. LOAD AND VALIDATE RAW BATCHES
# ============================================================

def load_verified_batches(
    directory: Path,
    config: dict,
    source_type: str,
) -> tuple[pd.DataFrame, pd.DataFrame]:

    frames: list[pd.DataFrame] = []

    batch_records: list[dict] = []

    excluded_files = 0

    for path in sorted(directory.glob("mid_*.json")):

        if path.name.endswith(".metadata.json"):

            continue

        match = BATCH_PATTERN.fullmatch(
            path.name
        )

        if match is None:

            excluded_files += 1

            continue

        start_text, end_text = match.groups()

        start_date = date.fromisoformat(
            start_text
        )

        end_date = date.fromisoformat(
            end_text
        )

        metadata_path = path.with_suffix(
            ".metadata.json"
        )

        if not metadata_path.is_file():

            raise FileNotFoundError(
                f"Missing metadata: {metadata_path}"
            )

        metadata = json.loads(
            metadata_path.read_text(
                encoding="utf-8"
            )
        )

        parameters = build_request_parameters(
            start_date,
            end_date,
            config["settlement_timezone"],
        )

        metrics = validate_cached_batch(
            file_path=path,
            metadata_path=metadata_path,
            parameters=parameters,
            config=config,
            start_date=start_date,
            end_date=end_date,
        )

        for field, value in metrics.items():

            if metadata.get(field) != value:

                raise ValueError(
                    f"{path.name}: metadata mismatch "
                    f"for {field}."
                )

        if metrics["empty_response"]:

            raise ValueError(
                f"{path.name}: empty response."
            )

        if metrics["missing_settlement_periods"]:

            raise ValueError(
                f"{path.name}: missing settlement periods."
            )

        if metrics["repeated_business_keys"]:

            raise ValueError(
                f"{path.name}: repeated business keys."
            )

        if (
            metadata["settlement_start_date"]
            != start_date.isoformat()
        ):

            raise ValueError(
                f"{path.name}: invalid start date metadata."
            )

        if (
            metadata["settlement_end_date"]
            != end_date.isoformat()
        ):

            raise ValueError(
                f"{path.name}: invalid end date metadata."
            )

        ingestion_timestamp = pd.Timestamp(
            metadata["ingested_at_utc"]
        )

        if (
            pd.isna(ingestion_timestamp)
            or ingestion_timestamp.tzinfo is None
        ):

            raise ValueError(
                f"{path.name}: invalid ingestion timestamp."
            )

        ingestion_timestamp = (
            ingestion_timestamp.tz_convert("UTC")
        )

        payload = json.loads(
            path.read_bytes()
        )

        frame = pd.DataFrame(payload)

        frame["startTime"] = pd.to_datetime(
            frame["startTime"],
            utc=True,
            errors="raise",
        )

        frame["price"] = pd.to_numeric(
            frame["price"],
            errors="raise",
        )

        frame["volume"] = pd.to_numeric(
            frame["volume"],
            errors="raise",
        )

        frame["ingested_at_utc"] = (
            ingestion_timestamp
        )

        frame["source_file"] = path.name

        frame["source_type"] = source_type

        frames.append(frame)

        batch_records.append({
            "filename": path.name,
            "source_type": source_type,
            "start_date": start_date.isoformat(),
            "end_date": end_date.isoformat(),
            "records": len(frame),
            "sha256": metadata["sha256"],
            "ingested_at_utc": ingestion_timestamp,
        })

    if not frames:

        raise RuntimeError(
            f"No valid batches found in {directory}."
        )

    data = pd.concat(
        frames,
        ignore_index=True,
    )

    batches = pd.DataFrame(
        batch_records
    )

    print(
        f"{source_type}: "
        f"{len(batches):,} verified batches"
    )

    print(
        f"{source_type}: "
        f"{len(data):,} provider records"
    )

    print(
        f"{source_type}: "
        f"{excluded_files:,} sample/probe files excluded"
    )

    return data, batches


# ============================================================
# 4. COMPARE HISTORICAL AND REPLAY RECORDS
# ============================================================

def compare_versions(
    historical: pd.DataFrame,
    replay: pd.DataFrame,
) -> pd.DataFrame:

    historical_window = historical.loc[
        historical["settlementDate"].between(
            REPLAY_START.isoformat(),
            REPLAY_END.isoformat(),
        )
    ].copy()

    comparison = historical_window.merge(
        replay,
        on=BUSINESS_KEY,
        how="outer",
        suffixes=("_historical", "_replay"),
        indicator=True,
        validate="one_to_one",
    )

    comparison["comparison_status"] = (
        "unchanged"
    )

    comparison.loc[
        comparison["_merge"] == "left_only",
        "comparison_status",
    ] = "absent_from_replay"

    comparison.loc[
        comparison["_merge"] == "right_only",
        "comparison_status",
    ] = "newly_available"

    both_present = (
        comparison["_merge"] == "both"
    )

    price_changed = (
        both_present
        & (
            comparison["price_historical"]
            != comparison["price_replay"]
        )
    )

    volume_changed = (
        both_present
        & (
            comparison["volume_historical"]
            != comparison["volume_replay"]
        )
    )

    comparison.loc[
        price_changed & ~volume_changed,
        "comparison_status",
    ] = "price_changed"

    comparison.loc[
        volume_changed & ~price_changed,
        "comparison_status",
    ] = "volume_changed"

    comparison.loc[
        price_changed & volume_changed,
        "comparison_status",
    ] = "price_and_volume_changed"

    comparison["price_difference"] = (
        comparison["price_replay"]
        - comparison["price_historical"]
    )

    comparison["volume_difference"] = (
        comparison["volume_replay"]
        - comparison["volume_historical"]
    )

    return comparison


# ============================================================
# 5. DETECT AMBIGUOUS RECORD VERSIONS
# ============================================================

def detect_ambiguous_versions(
    combined: pd.DataFrame,
) -> pd.DataFrame:

    version_key = (
        BUSINESS_KEY
        + ["ingested_at_utc"]
    )

    distinct_versions = combined.drop_duplicates(
        subset=version_key + VALUE_COLUMNS
    )

    ambiguous = distinct_versions.loc[
        distinct_versions.duplicated(
            subset=version_key,
            keep=False,
        )
    ].copy()

    return ambiguous


# ============================================================
# 6. RECONCILE RECORDS
# ============================================================

def reconcile_latest(
    combined: pd.DataFrame,
) -> pd.DataFrame:

    ambiguous = detect_ambiguous_versions(
        combined
    )

    if not ambiguous.empty:

        raise ValueError(
            "Conflicting values share the same "
            "business key and ingestion timestamp."
        )

    ordered = combined.sort_values(
        by=(
            BUSINESS_KEY
            + [
                "ingested_at_utc",
                "source_file",
                "source_type",
            ]
        ),
        ascending=True,
        kind="stable",
    )

    resolved = ordered.drop_duplicates(
        subset=BUSINESS_KEY,
        keep="last",
    ).copy()

    resolved = resolved.sort_values(
        BUSINESS_KEY
    ).reset_index(drop=True)

    return resolved


# ============================================================
# 7. COVERAGE AND ANALYTICAL PRICE
# ============================================================

def calculate_coverage(
    data: pd.DataFrame,
    config: dict,
) -> dict:

    calendar = build_settlement_calendar(
        HISTORICAL_START,
        HISTORICAL_END,
        config["settlement_timezone"],
    )

    expected_periods = set(
        zip(
            calendar["settlementDate"].tolist(),
            calendar["settlementPeriod"].tolist(),
            strict=True,
        )
    )

    expected_keys = {
        (settlement_date, period, provider)
        for settlement_date, period in expected_periods
        for provider in config["data_providers"]
    }

    observed_keys = set(
        zip(
            data["settlementDate"].tolist(),
            data["settlementPeriod"].tolist(),
            data["dataProvider"].tolist(),
            strict=True,
        )
    )

    observed_periods = {
        (settlement_date, period)
        for settlement_date, period, _ in observed_keys
    }

    active = data.loc[
        data["volume"] > 0
    ]

    active_periods = set(
        zip(
            active["settlementDate"].tolist(),
            active["settlementPeriod"].tolist(),
            strict=True,
        )
    )

    missing_keys = (
        expected_keys - observed_keys
    )

    unexpected_keys = (
        observed_keys - expected_keys
    )

    missing_periods = (
        expected_periods - observed_periods
    )

    periods_without_active_price = (
        expected_periods - active_periods
    )

    return {
        "records": len(data),
        "expected_provider_records": len(expected_keys),
        "unique_provider_records": len(observed_keys),
        "missing_provider_records": len(missing_keys),
        "unexpected_provider_records": len(unexpected_keys),
        "expected_settlement_periods": len(expected_periods),
        "observed_settlement_periods": len(
            observed_periods & expected_periods
        ),
        "missing_settlement_periods": len(missing_periods),
        "active_settlement_periods": len(
            active_periods & expected_periods
        ),
        "periods_without_active_price": len(
            periods_without_active_price
        ),
        "record_completeness_pct": (
            len(observed_keys & expected_keys)
            / len(expected_keys)
            * 100
        ),
        "active_price_coverage_pct": (
            len(active_periods & expected_periods)
            / len(expected_periods)
            * 100
        ),
    }


def calculate_analytical_prices(
    data: pd.DataFrame,
    config: dict,
) -> pd.DataFrame:

    active = data.loc[
        data["volume"] > 0
    ].copy()

    active["price_volume"] = (
        active["price"] * active["volume"]
    )

    aggregated = active.groupby(
        PERIOD_KEY,
        as_index=False,
    ).agg(
        total_volume=("volume", "sum"),
        weighted_value=("price_volume", "sum"),
        active_providers=("dataProvider", "nunique"),
    )

    aggregated["analytical_price"] = (
        aggregated["weighted_value"]
        / aggregated["total_volume"]
    )

    calendar = build_settlement_calendar(
        HISTORICAL_START,
        HISTORICAL_END,
        config["settlement_timezone"],
    )

    result = calendar.merge(
        aggregated,
        on=PERIOD_KEY,
        how="left",
        validate="one_to_one",
    )

    result["total_volume"] = (
        result["total_volume"].fillna(0.0)
    )

    result["active_providers"] = (
        result["active_providers"]
        .fillna(0)
        .astype(int)
    )

    return result


# ============================================================
# 8. SYNTHETIC RECONCILIATION CHECKS
# ============================================================

def run_synthetic_checks(
    historical: pd.DataFrame,
) -> None:

    section("SYNTHETIC RECONCILIATION CHECKS")

    # These records are artificial test cases.
    # They are never included in the real dataset.

    original = historical.iloc[[0]].copy()

    newer = original.copy()

    newer["price"] = newer["price"] + 10.0

    newer["ingested_at_utc"] = (
        newer["ingested_at_utc"]
        + pd.Timedelta(days=1)
    )

    newer["source_type"] = "synthetic_revision"

    revised_input = pd.concat(
        [original, newer],
        ignore_index=True,
    )

    revised_output = reconcile_latest(
        revised_input
    )

    check(
        "Synthetic revised price retains latest version",
        len(revised_output) == 1
        and revised_output["price"].equals(
            newer["price"].reset_index(drop=True)
        ),
    )

    identical = original.copy()

    identical_input = pd.concat(
        [original, identical],
        ignore_index=True,
    )

    identical_output = reconcile_latest(
        identical_input
    )

    check(
        "Synthetic identical versions deduplicate safely",
        len(identical_output) == 1,
    )

    conflicting = original.copy()

    conflicting["volume"] = (
        conflicting["volume"] + 100.0
    )

    conflicting_input = pd.concat(
        [original, conflicting],
        ignore_index=True,
    )

    conflict_rejected = False

    try:

        reconcile_latest(
            conflicting_input
        )

    except ValueError:

        conflict_rejected = True

    check(
        "Synthetic same-timestamp conflict is rejected",
        conflict_rejected,
    )

    absent_input = pd.concat(
        [original, newer.iloc[0:0]],
        ignore_index=True,
    )

    absent_output = reconcile_latest(
        absent_input
    )

    check(
        "Synthetic absent newer record retains prior observation",
        len(absent_output) == 1,
    )

    reversed_input = pd.concat(
        [newer, original],
        ignore_index=True,
    )

    reversed_output = reconcile_latest(
        reversed_input
    )

    check(
        "Synthetic reconciliation is independent of input order",
        reversed_output.equals(revised_output),
    )


# ============================================================
# 9. MAIN ANALYSIS
# ============================================================

def main() -> None:

    checks.clear()

    section(
        "GREENGRID PRICE INCREMENTAL RECONCILIATION"
    )

    original_config = load_config()

    config = original_config["sources"]["prices"]

    production_raw = (
        ROOT_DIR / config["raw_directory"]
    )

    production_state = (
        ROOT_DIR
        / config["incremental"]["state_file"]
    )

    production_settings = (
        ROOT_DIR / "config" / "settings.yaml"
    )

    raw_before = snapshot_directory(
        production_raw
    )

    state_before = snapshot_file(
        production_state
    )

    settings_before = snapshot_file(
        production_settings
    )

    # --------------------------------------------------------
    # Historical dataset
    # --------------------------------------------------------

    section("1. VERIFIED HISTORICAL DATASET")

    historical, historical_batches = (
        load_verified_batches(
            directory=production_raw,
            config=config,
            source_type="historical",
        )
    )

    check(
        "Historical dataset contains 24 batches",
        len(historical_batches) == 24,
    )

    check(
        "Historical dataset contains 69,690 records",
        len(historical) == 69690,
    )

    check(
        "Historical business keys are unique",
        not bool(
            historical.duplicated(
                subset=BUSINESS_KEY
            ).any()
        ),
    )

    check(
        "Historical start date is correct",
        historical["settlementDate"].min()
        == HISTORICAL_START.isoformat(),
    )

    check(
        "Historical end date is correct",
        historical["settlementDate"].max()
        == HISTORICAL_END.isoformat(),
    )

    historical_coverage = calculate_coverage(
        historical,
        config,
    )

    print(
        json.dumps(
            historical_coverage,
            indent=4,
        )
    )

    # --------------------------------------------------------
    # Isolated live replay
    # --------------------------------------------------------

    with TemporaryDirectory(
        prefix="greengrid_price_reconciliation_"
    ) as temporary_directory:

        replay_root = Path(
            temporary_directory
        )

        replay_raw = replay_root / "raw"

        replay_state = (
            replay_root
            / "state"
            / "prices_watermark.json"
        )

        replay_config = deepcopy(
            original_config
        )

        replay_settings = (
            replay_config["sources"]["prices"]
        )

        replay_settings["raw_directory"] = str(
            replay_raw
        )

        replay_settings["incremental"][
            "state_file"
        ] = str(
            replay_state
        )

        replay_settings["incremental"][
            "initial_watermark"
        ] = "2026-11-30T00:00:00Z"

        replay_settings["incremental"][
            "availability_lag_days"
        ] = 1

        replay_settings["incremental"][
            "overlap_days"
        ] = 7

        replay_settings["batch_days"] = 31

        section("2. ISOLATED LIVE REPLAY")

        check(
            "Replay raw directory is isolated",
            replay_raw.resolve()
            != production_raw.resolve(),
        )

        check(
            "Replay watermark is isolated",
            replay_state.resolve()
            != production_state.resolve(),
        )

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

            replay_result = (
                prices_incremental.ingest_prices_incremental(
                    as_of_date=REPLAY_AS_OF,
                )
            )

        check(
            "Live replay completed successfully",
            replay_result["status"] == "completed",
        )

        check(
            "Replay watermark advanced correctly",
            replay_result["new_watermark"]
            == REPLAY_END.isoformat(),
        )

        replay, replay_batches = (
            load_verified_batches(
                directory=replay_raw,
                config=replay_settings,
                source_type="replay",
            )
        )

        check(
            "Replay contains two verified batches",
            len(replay_batches) == 2,
        )

        check(
            "Replay business keys are unique",
            not bool(
                replay.duplicated(
                    subset=BUSINESS_KEY
                ).any()
            ),
        )

        check(
            "Replay records fall within expected dates",
            bool(
                replay["settlementDate"].between(
                    REPLAY_START.isoformat(),
                    REPLAY_END.isoformat(),
                ).all()
            ),
        )

        check(
            "Replay start date is correct",
            replay["settlementDate"].min()
            == REPLAY_START.isoformat(),
        )

        check(
            "Replay end date is correct",
            replay["settlementDate"].max()
            == REPLAY_END.isoformat(),
        )

        # ----------------------------------------------------
        # Compare overlapping records
        # ----------------------------------------------------

        section("3. HISTORICAL VS REPLAY COMPARISON")

        comparison = compare_versions(
            historical,
            replay,
        )

        status_counts = (
            comparison["comparison_status"]
            .value_counts()
            .to_dict()
        )

        statuses = [
            "unchanged",
            "price_changed",
            "volume_changed",
            "price_and_volume_changed",
            "newly_available",
            "absent_from_replay",
        ]

        for status in statuses:

            print(
                f"{status}: "
                f"{status_counts.get(status, 0):,}"
            )

        historical_window = historical.loc[
            historical["settlementDate"].between(
                REPLAY_START.isoformat(),
                REPLAY_END.isoformat(),
            )
        ]

        overlapping = comparison.loc[
            comparison["_merge"] == "both"
        ].copy()

        newly_available = comparison.loc[
            comparison["_merge"] == "right_only"
        ].copy()

        absent_from_replay = comparison.loc[
            comparison["_merge"] == "left_only"
        ].copy()

        changed = comparison.loc[
            comparison["comparison_status"].isin([
                "price_changed",
                "volume_changed",
                "price_and_volume_changed",
            ])
        ].copy()

        check(
            "Overlapping business keys were detected",
            not overlapping.empty,
        )

        check(
            "Historical overlap accounting reconciles",
            len(overlapping) + len(absent_from_replay)
            == len(historical_window),
        )

        check(
            "Replay overlap accounting reconciles",
            len(overlapping) + len(newly_available)
            == len(replay),
        )

        check(
            "Comparison status counts reconcile",
            sum(status_counts.values())
            == len(comparison),
        )

        check(
            "Replay observations are newer than historical versions",
            bool(
                (
                    overlapping["ingested_at_utc_replay"]
                    > overlapping[
                        "ingested_at_utc_historical"
                    ]
                ).all()
            ),
        )

        if not changed.empty:

            print("\nChanged observations:")

            print(
                changed[
                    BUSINESS_KEY
                    + [
                        "comparison_status",
                        "price_historical",
                        "price_replay",
                        "volume_historical",
                        "volume_replay",
                    ]
                ].head(20).to_string(index=False)
            )

        else:

            print(
                "\nNo price or volume changes detected "
                "within the replay window."
            )

        if not absent_from_replay.empty:

            print(
                "\nPreviously observed records "
                "absent from replay:"
            )

            print(
                absent_from_replay[
                    BUSINESS_KEY
                ].head(20).to_string(index=False)
            )

        if not newly_available.empty:

            print(
                "\nNewly available provider records:"
            )

            print(
                newly_available[
                    BUSINESS_KEY
                ].head(20).to_string(index=False)
            )

        # ----------------------------------------------------
        # Combine and reconcile
        # ----------------------------------------------------

        section("4. COMBINED DATASET RECONCILIATION")

        combined = pd.concat(
            [historical, replay],
            ignore_index=True,
        )

        overlapping_rows = combined.loc[
            combined.duplicated(
                subset=BUSINESS_KEY,
                keep=False,
            )
        ]

        ambiguous = detect_ambiguous_versions(
            combined
        )

        check(
            "No ambiguous same-timestamp versions",
            ambiguous.empty,
        )

        resolved = reconcile_latest(
            combined
        )

        excess_records = (
            len(combined) - len(resolved)
        )

        print(
            f"Historical records: {len(historical):,}"
        )

        print(
            f"Replay records: {len(replay):,}"
        )

        print(
            f"Combined raw records: {len(combined):,}"
        )

        print(
            f"Overlapping business keys: {len(overlapping):,}"
        )

        print(
            f"Rows involved in overlaps: {len(overlapping_rows):,}"
        )

        print(
            f"Excess versions removed: {excess_records:,}"
        )

        print(
            f"Resolved provider records: {len(resolved):,}"
        )

        check(
            "Combined raw record count reconciles",
            len(combined)
            == len(historical) + len(replay),
        )

        check(
            "Excess versions equal overlapping keys",
            excess_records == len(overlapping),
        )

        check(
            "Resolved record count reconciles",
            len(resolved)
            == len(historical) + len(newly_available),
        )

        check(
            "Resolved business keys are unique",
            not bool(
                resolved.duplicated(
                    subset=BUSINESS_KEY
                ).any()
            ),
        )

        check(
            "Resolved dataset preserves historical observations",
            len(resolved) >= len(historical),
        )

        latest_timestamps = (
            combined.groupby(
                BUSINESS_KEY,
                as_index=False,
            ).agg(
                expected_latest_timestamp=(
                    "ingested_at_utc",
                    "max",
                ),
            )
            )

        latest_validation = resolved.merge(
            latest_timestamps,
            on=BUSINESS_KEY,
            how="left",
            validate="one_to_one",
        )

        check(
            "Every resolved record uses latest ingestion timestamp",
            bool(
                (
                    latest_validation["ingested_at_utc"]
                    == latest_validation[
                        "expected_latest_timestamp"
                    ]
                ).all()
            ),
        )

        resolved_replay = resolved.loc[
            resolved["source_type"] == "replay"
        ]

        check(
            "All replay records are retained as latest versions",
            len(resolved_replay) == len(replay),
        )

        absent_validation = absent_from_replay[
            BUSINESS_KEY
        ].merge(
            resolved[
                BUSINESS_KEY + ["source_type"]
            ],
            on=BUSINESS_KEY,
            how="left",
            validate="one_to_one",
        )

        check(
            "Previously observed but absent records are preserved",
            bool(
                (
                    absent_validation["source_type"]
                    == "historical"
                ).all()
            ),
        )

        # ----------------------------------------------------
        # Coverage validation
        # ----------------------------------------------------

        section("5. POST-RECONCILIATION COVERAGE")

        resolved_coverage = calculate_coverage(
            resolved,
            config,
        )

        coverage_comparison = pd.DataFrame([
            {
                "dataset": "historical",
                **historical_coverage,
            },
            {
                "dataset": "resolved",
                **resolved_coverage,
            },
        ])

        print(
            coverage_comparison.to_string(
                index=False
            )
        )

        check(
            "Expected provider record count remains 69,888",
            resolved_coverage[
                "expected_provider_records"
            ] == 69888,
        )

        check(
            "Expected settlement periods remain 34,944",
            resolved_coverage[
                "expected_settlement_periods"
            ] == 34944,
        )

        check(
            "No unexpected provider business keys",
            resolved_coverage[
                "unexpected_provider_records"
            ] == 0,
        )

        check(
            "No entirely missing settlement periods",
            resolved_coverage[
                "missing_settlement_periods"
            ] == 0,
        )

        check(
            "Provider record completeness does not decrease",
            resolved_coverage[
                "record_completeness_pct"
            ] >= historical_coverage[
                "record_completeness_pct"
            ],
        )

        check(
            "Missing provider record count reconciles",
            resolved_coverage[
                "missing_provider_records"
            ]
            == historical_coverage[
                "missing_provider_records"
            ] - len(newly_available),
        )

        # ----------------------------------------------------
        # Analytical settlement price validation
        # ----------------------------------------------------

        section("6. ANALYTICAL SETTLEMENT PRICES")

        analytical = calculate_analytical_prices(
            resolved,
            config,
        )

        active_prices = analytical[
            "analytical_price"
        ].dropna()

        missing_prices = int(
            analytical["analytical_price"]
            .isna()
            .sum()
        )

        negative_prices = int(
            (
                analytical["analytical_price"] < 0
            ).sum()
        )

        print(
            f"Settlement periods: {len(analytical):,}"
        )

        print(
            f"Available analytical prices: "
            f"{len(active_prices):,}"
        )

        print(
            f"Unavailable analytical prices: "
            f"{missing_prices:,}"
        )

        print(
            f"Negative analytical prices: "
            f"{negative_prices:,}"
        )

        print(
            f"Mean analytical price: "
            f"GBP {active_prices.mean():,.4f}/MWh"
        )

        print(
            f"Minimum analytical price: "
            f"GBP {active_prices.min():,.4f}/MWh"
        )

        print(
            f"Maximum analytical price: "
            f"GBP {active_prices.max():,.4f}/MWh"
        )

        check(
            "Analytical dataset contains one row per period",
            len(analytical) == 34944
            and not bool(
                analytical.duplicated(
                    subset=PERIOD_KEY
                ).any()
            ),
        )

        check(
            "Available prices reconcile with active coverage",
            len(active_prices)
            == resolved_coverage[
                "active_settlement_periods"
            ],
        )

        check(
            "Unavailable prices reconcile with coverage gaps",
            missing_prices
            == resolved_coverage[
                "periods_without_active_price"
            ],
        )

        check(
            "Zero-volume periods retain null analytical prices",
            bool(
                analytical.loc[
                    analytical["total_volume"] == 0,
                    "analytical_price",
                ].isna().all()
            ),
        )

        check(
            "Positive-volume periods have analytical prices",
            bool(
                analytical.loc[
                    analytical["total_volume"] > 0,
                    "analytical_price",
                ].notna().all()
            ),
        )

        check(
            "Negative electricity prices remain represented",
            negative_prices > 0,
        )

        # ----------------------------------------------------
        # Reconciliation behaviour with synthetic data
        # ----------------------------------------------------

        run_synthetic_checks(
            historical
        )

        # ----------------------------------------------------
        # Final reconciliation summary
        # ----------------------------------------------------

        section("7. RECONCILIATION SUMMARY")

        summary = {
            "historical_batches": len(historical_batches),
            "replay_batches": len(replay_batches),
            "historical_records": len(historical),
            "replay_records": len(replay),
            "combined_raw_records": len(combined),
            "overlapping_business_keys": len(overlapping),
            "unchanged_observations": int(
                status_counts.get("unchanged", 0)
            ),
            "changed_observations": len(changed),
            "newly_available_records": len(newly_available),
            "absent_from_replay": len(absent_from_replay),
            "ambiguous_versions": len(ambiguous),
            "excess_versions_removed": excess_records,
            "resolved_records": len(resolved),
            "missing_provider_records": (
                resolved_coverage["missing_provider_records"]
            ),
            "missing_settlement_periods": (
                resolved_coverage["missing_settlement_periods"]
            ),
            "record_completeness_pct": round(
                resolved_coverage["record_completeness_pct"],
                6,
            ),
            "active_price_coverage_pct": round(
                resolved_coverage["active_price_coverage_pct"],
                6,
            ),
            "analytical_price_records": len(analytical),
            "available_analytical_prices": len(active_prices),
            "unavailable_analytical_prices": missing_prices,
            "negative_analytical_prices": negative_prices,
        }

        print(
            json.dumps(
                summary,
                indent=4,
            )
        )

    # --------------------------------------------------------
    # Production safety
    # --------------------------------------------------------

    section("8. PRODUCTION DATA SAFETY")

    check(
        "Temporary replay directory removed",
        not replay_root.exists(),
    )

    check(
        "Production raw and metadata files remain unchanged",
        snapshot_directory(production_raw)
        == raw_before,
    )

    check(
        "Production watermark remains unchanged",
        snapshot_file(production_state)
        == state_before,
    )

    check(
        "Production configuration remains unchanged",
        snapshot_file(production_settings)
        == settings_before,
    )

    # --------------------------------------------------------
    # Final validation report
    # --------------------------------------------------------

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
            "Price reconciliation validation failed."
        )

    print(
        "\nPRICE INCREMENTAL RECONCILIATION PASSED"
    )

    print(
        "Production data and configuration "
        "remain unchanged."
    )


if __name__ == "__main__":

    main()