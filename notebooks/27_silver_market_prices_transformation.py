# Databricks notebook source
# pyright: reportUndefinedVariable=false

from pathlib import Path


# COMMAND ----------
# 1. Configuration

spark.conf.set("spark.sql.session.timeZone", "UTC")

PRICES_TABLE = "greengrid.silver.market_prices"
INDEX_TABLE = "greengrid.silver.market_price_index"

PRICES_VIEW = "staged_market_prices"
INDEX_VIEW = "staged_market_price_index"

EXPECTED_PROVIDER_RECORDS = 69690
EXPECTED_SETTLEMENT_PERIODS = 34944
EXPECTED_PROVIDER_COUNT = 2
EXPECTED_MISSING_PROVIDER_RECORDS = 198
EXPECTED_UNAVAILABLE_PERIODS = 19

HISTORICAL_START = "2025-01-01 00:00:00"
HISTORICAL_END = "2026-12-29 23:30:00"


# COMMAND ----------
# 2. Locate transformation SQL

current_directory = Path.cwd()

project_root = next(
    (
        directory
        for directory in (
            current_directory,
            *current_directory.parents,
        )
        if (
            directory
            / "sql"
            / "transformations"
            / "05_market_prices_silver.sql"
        ).is_file()
    ),
    None,
)

if project_root is None:
    raise FileNotFoundError(
        "Could not locate transformation SQL."
    )

sql_path = (
    project_root
    / "sql"
    / "transformations"
    / "05_market_prices_silver.sql"
)

transformation_sql = sql_path.read_text(
    encoding="utf-8"
)

spark.sql(
    transformation_sql
).createOrReplaceTempView(PRICES_VIEW)


# COMMAND ----------
# 3. Reusable validation function

def run_checks(
    checks: list[tuple[str, str, int]],
) -> None:

    passed_count = 0
    failed_checks = []

    for name, query, expected in checks:

        actual = spark.sql(query).collect()[0][0]

        passed = actual == expected

        if passed:
            passed_count += 1
        else:
            failed_checks.append(name)

        status = "PASS" if passed else "FAIL"

        print(
            f"[{status}] {name} | "
            f"expected={expected:,} | actual={actual}"
        )

    print("-" * 65)

    print(
        f"Checks passed: "
        f"{passed_count}/{len(checks)}"
    )

    if failed_checks:
        raise ValueError(
            "Validation failed: "
            + ", ".join(failed_checks)
        )


# COMMAND ----------
# 4. Validate provider-level price records

def validate_prices(table: str) -> None:

    checks = [

        (
            "Expected provider records",
            f"""
            SELECT COUNT(*)
            FROM {table}
            """,
            EXPECTED_PROVIDER_RECORDS,
        ),

        (
            "Unique provider business keys",
            f"""
            SELECT COUNT(
                DISTINCT STRUCT(
                    settlement_date,
                    settlement_period,
                    data_provider
                )
            )
            FROM {table}
            """,
            EXPECTED_PROVIDER_RECORDS,
        ),

        (
            "Valid provider attributes",
            f"""
            SELECT COUNT(*)
            FROM {table}
            WHERE NOT COALESCE(
                dataset = 'MID'
                AND data_provider IN (
                    'APXMIDP',
                    'N2EXMIDP'
                )
                AND settlement_time IS NOT NULL
                AND settlement_date IS NOT NULL
                AND settlement_period BETWEEN 1 AND 50
                AND price_gbp_mwh IS NOT NULL
                AND volume_mwh >= 0,
                FALSE
            )
            """,
            0,
        ),

        (
            "Valid timestamp alignment",
            f"""
            SELECT COUNT(*)
            FROM {table}
            WHERE MINUTE(settlement_time) NOT IN (0, 30)
                OR settlement_time != DATE_TRUNC(
                    'MINUTE', settlement_time
                )
            """,
            0,
        ),

        (
            "Expected historical coverage boundaries",
            f"""
            SELECT COUNT(*)
            FROM {table}
            WHERE settlement_time
                < TIMESTAMP '{HISTORICAL_START}'
                OR settlement_time
                > TIMESTAMP '{HISTORICAL_END}'
            """,
            0,
        ),

        (
            "Valid local settlement dates",
            f"""
            SELECT COUNT(*)
            FROM {table}
            WHERE settlement_date != CAST(
                FROM_UTC_TIMESTAMP(
                    settlement_time,
                    'Europe/London'
                ) AS DATE
            )
            """,
            0,
        ),

        (
            "Valid settlement period mapping",
            f"""
            SELECT COUNT(*)
            FROM {table}
            WHERE settlement_period != (
                CAST(
                    TIMESTAMPDIFF(
                        MINUTE,
                        TO_UTC_TIMESTAMP(
                            CAST(
                                settlement_date AS TIMESTAMP
                            ),
                            'Europe/London'
                        ),
                        settlement_time
                    ) / 30 AS INT
                ) + 1
            )
            """,
            0,
        ),

        (
            "Expected positive-volume provider records",
            f"""
            SELECT COUNT(*)
            FROM {table}
            WHERE volume_mwh > 0
            """,
            35014,
        ),

        (
            "Source lineage preserved",
            f"""
            SELECT COUNT(*)
            FROM {table}
            WHERE source_file IS NULL
                OR source_sha256 IS NULL
                OR source_row_number IS NULL
                OR audit_batch_id IS NULL
                OR audit_run_id IS NULL
            """,
            0,
        ),

    ]

    run_checks(checks)


print("=" * 65)
print("STAGED MARKET PRICE VALIDATION")
print("=" * 65)

validate_prices(PRICES_VIEW)


# COMMAND ----------
# 5. Build complete half-hourly price benchmark

spark.sql(
    f"""
    CREATE OR REPLACE TEMP VIEW {INDEX_VIEW}
    AS

    WITH calendar AS (

        SELECT EXPLODE(
            SEQUENCE(
                TIMESTAMP '{HISTORICAL_START}',
                TIMESTAMP '{HISTORICAL_END}',
                INTERVAL 30 MINUTES
            )
        ) AS settlement_time

    ),

    local_calendar AS (

        SELECT
            settlement_time,

            CAST(
                FROM_UTC_TIMESTAMP(
                    settlement_time,
                    'Europe/London'
                ) AS DATE
            ) AS settlement_date

        FROM calendar

    ),

    aggregated AS (

        SELECT
            c.settlement_time,
            c.settlement_date,

            COUNT(p.data_provider)
                AS observed_provider_count,

            COUNT_IF(p.volume_mwh > 0)
                AS active_provider_count,

            SUM(
                CASE
                    WHEN p.volume_mwh > 0
                    THEN p.volume_mwh
                END
            ) AS active_volume_mwh,

            SUM(
                CASE
                    WHEN p.volume_mwh > 0
                    THEN p.price_gbp_mwh * p.volume_mwh
                END
            ) AS weighted_price_numerator,

            MIN(
                CASE
                    WHEN p.volume_mwh > 0
                    THEN p.price_gbp_mwh
                END
            ) AS minimum_active_price,

            MAX(
                CASE
                    WHEN p.volume_mwh > 0
                    THEN p.price_gbp_mwh
                END
            ) AS maximum_active_price

        FROM local_calendar AS c

        LEFT JOIN {PRICES_VIEW} AS p
            ON c.settlement_time = p.settlement_time

        GROUP BY
            c.settlement_time,
            c.settlement_date

    )

    SELECT
        settlement_time,
        settlement_date,

        CAST(
            TIMESTAMPDIFF(
                MINUTE,
                TO_UTC_TIMESTAMP(
                    CAST(settlement_date AS TIMESTAMP),
                    'Europe/London'
                ),
                settlement_time
            ) / 30 AS INT
        ) + 1 AS settlement_period,

        observed_provider_count,

        active_provider_count,

        {EXPECTED_PROVIDER_COUNT}
            - observed_provider_count
            AS missing_provider_count,

        COALESCE(
            active_volume_mwh, 0
        ) AS reported_active_volume_mwh,

        CAST(
            weighted_price_numerator
            / NULLIF(active_volume_mwh, 0)
            AS DECIMAL(18, 6)
        ) AS benchmark_price_gbp_mwh,

        minimum_active_price,
        maximum_active_price,

        CASE
            WHEN active_provider_count > 0
            THEN 'available'
            ELSE 'unavailable'
        END AS price_quality_status,

        CASE
            WHEN observed_provider_count = 2
            THEN 'complete'
            WHEN observed_provider_count = 1
            THEN 'partial'
            ELSE 'missing'
        END AS provider_coverage_status,

        CURRENT_TIMESTAMP()
            AS silver_processed_at_utc

    FROM aggregated
    """
)


# COMMAND ----------
# 6. Validate combined price benchmark

def validate_index(table: str) -> None:

    checks = [

        (
            "Expected settlement calendar size",
            f"""
            SELECT COUNT(*)
            FROM {table}
            """,
            EXPECTED_SETTLEMENT_PERIODS,
        ),

        (
            "Unique settlement timestamps",
            f"""
            SELECT COUNT(DISTINCT settlement_time)
            FROM {table}
            """,
            EXPECTED_SETTLEMENT_PERIODS,
        ),

        (
            "Unique settlement date and period keys",
            f"""
            SELECT COUNT(
                DISTINCT STRUCT(
                    settlement_date,
                    settlement_period
                )
            )
            FROM {table}
            """,
            EXPECTED_SETTLEMENT_PERIODS,
        ),

        (
            "Provider record reconciliation",
            f"""
            SELECT SUM(observed_provider_count)
            FROM {table}
            """,
            EXPECTED_PROVIDER_RECORDS,
        ),

        (
            "Expected missing provider records",
            f"""
            SELECT SUM(missing_provider_count)
            FROM {table}
            """,
            EXPECTED_MISSING_PROVIDER_RECORDS,
        ),

        (
            "Expected unavailable benchmark prices",
            f"""
            SELECT COUNT(*)
            FROM {table}
            WHERE benchmark_price_gbp_mwh IS NULL
            """,
            EXPECTED_UNAVAILABLE_PERIODS,
        ),

        (
            "Correct unavailable price classification",
            f"""
            SELECT COUNT(*)
            FROM {table}
            WHERE (
                active_provider_count = 0
                AND benchmark_price_gbp_mwh IS NOT NULL
            )
            OR (
                active_provider_count > 0
                AND benchmark_price_gbp_mwh IS NULL
            )
            """,
            0,
        ),

        (
            "Valid provider counts",
            f"""
            SELECT COUNT(*)
            FROM {table}
            WHERE NOT COALESCE(
                observed_provider_count BETWEEN 0 AND 2
                AND active_provider_count BETWEEN 0
                    AND observed_provider_count
                AND missing_provider_count BETWEEN 0 AND 2,
                FALSE
            )
            """,
            0,
        ),

        (
            "Benchmark within active provider price range",
            f"""
            SELECT COUNT(*)
            FROM {table}
            WHERE benchmark_price_gbp_mwh IS NOT NULL
                AND (
                    benchmark_price_gbp_mwh
                        < minimum_active_price - 0.000001
                    OR benchmark_price_gbp_mwh
                        > maximum_active_price + 0.000001
                )
            """,
            0,
        ),

        (
            "No negative reported active volume",
            f"""
            SELECT COUNT(*)
            FROM {table}
            WHERE reported_active_volume_mwh IS NULL
                OR reported_active_volume_mwh < 0
            """,
            0,
        ),

        (
            "Valid daily settlement calendar",
            f"""
            SELECT COUNT(*)
            FROM (
                SELECT
                    settlement_date,
                    COUNT(*) AS periods_in_day
                FROM {table}
                GROUP BY settlement_date
            )
            WHERE periods_in_day !=
                TIMESTAMPDIFF(
                    MINUTE,
                    TO_UTC_TIMESTAMP(
                        CAST(settlement_date AS TIMESTAMP),
                        'Europe/London'
                    ),
                    TO_UTC_TIMESTAMP(
                        CAST(
                            DATE_ADD(settlement_date, 1)
                            AS TIMESTAMP
                        ),
                        'Europe/London'
                    )
                ) / 30
            """,
            0,
        ),

    ]

    run_checks(checks)


print("=" * 65)
print("STAGED MARKET PRICE BENCHMARK VALIDATION")
print("=" * 65)

validate_index(INDEX_VIEW)


# COMMAND ----------
# 7. Publish managed Delta tables

spark.sql(
    f"""
    CREATE OR REPLACE TABLE {PRICES_TABLE}
    USING DELTA
    AS
    SELECT *
    FROM {PRICES_VIEW}
    """
)

print(f"Published: {PRICES_TABLE}")

spark.sql(
    f"""
    CREATE OR REPLACE TABLE {INDEX_TABLE}
    USING DELTA
    AS
    SELECT *
    FROM {INDEX_VIEW}
    """
)

print(f"Published: {INDEX_TABLE}")


# COMMAND ----------
# 8. Validate persisted tables

print("=" * 65)
print("PERSISTED MARKET PRICE VALIDATION")
print("=" * 65)

validate_prices(PRICES_TABLE)

print("=" * 65)
print("PERSISTED MARKET PRICE BENCHMARK VALIDATION")
print("=" * 65)

validate_index(INDEX_TABLE)


# COMMAND ----------
# 9. Transformation summary

provider_count = spark.table(
    PRICES_TABLE
).count()

period_count = spark.table(
    INDEX_TABLE
).count()

unavailable_count = spark.sql(
    f"""
    SELECT COUNT(*)
    FROM {INDEX_TABLE}
    WHERE benchmark_price_gbp_mwh IS NULL
    """
).collect()[0][0]

available_count = period_count - unavailable_count

coverage_pct = (
    available_count / period_count * 100
)

print("=" * 65)
print("GREENGRID SILVER MARKET PRICE TRANSFORMATION")
print("=" * 65)

print(f"Provider records: {provider_count:,}")
print(f"Settlement periods: {period_count:,}")
print(f"Available benchmark prices: {available_count:,}")
print(f"Unavailable benchmark prices: {unavailable_count:,}")
print(f"Benchmark price coverage: {coverage_pct:.4f}%")

print("Negative prices: preserved")
print("Zero-volume records: preserved")
print("Settlement calendar: validated")
print("Volume-weighted benchmark: validated")

print("-" * 65)
print("SILVER MARKET PRICE TRANSFORMATION PASSED")
print("=" * 65)


# COMMAND ----------
# 10. Preview benchmark

display(
    spark.table(INDEX_TABLE)
    .select(
        "settlement_time",
        "settlement_date",
        "settlement_period",
        "observed_provider_count",
        "active_provider_count",
        "benchmark_price_gbp_mwh",
        "price_quality_status",
    )
    .orderBy("settlement_time")
    .limit(15)
)


# COMMAND ----------
# 11. Preview unavailable prices

display(
    spark.sql(
        f"""
        SELECT *
        FROM {INDEX_TABLE}
        WHERE price_quality_status = 'unavailable'
        ORDER BY settlement_time
        """
    )
)