# Databricks notebook source
# pyright: reportUndefinedVariable=false

from pathlib import Path


# COMMAND ----------
# 1. Configuration

spark.conf.set("spark.sql.session.timeZone", "UTC")

HALF_HOURLY_TABLE = (
    "greengrid.gold.renewable_performance_half_hourly"
)

DAILY_TABLE = (
    "greengrid.gold.renewable_performance_daily"
)

CAPACITY_TABLE = (
    "greengrid.gold.project_capacity_summary"
)

HALF_HOURLY_VIEW = "staged_gold_half_hourly"
DAILY_VIEW = "staged_gold_daily"
CAPACITY_VIEW = "staged_gold_capacity"

EXPECTED_HALF_HOURLY = 104832
EXPECTED_DAILY = 2184
EXPECTED_GENERATION_AVAILABLE = 102672
EXPECTED_PRICE_AVAILABLE = 104775
EXPECTED_WEATHER_AVAILABLE = 103968
EXPECTED_PROJECTS = 14967


# COMMAND ----------
# 2. Locate Gold SQL files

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
            / "gold"
            / "01_renewable_performance_half_hourly.sql"
        ).is_file()
    ),
    None,
)

if project_root is None:
    raise FileNotFoundError(
        "Could not locate Gold SQL directory."
    )

sql_directory = project_root / "sql" / "gold"


def load_sql(filename: str) -> str:

    return (
        sql_directory / filename
    ).read_text(encoding="utf-8")


# COMMAND ----------
# 3. Stage all Gold models

spark.sql(
    load_sql(
        "01_renewable_performance_half_hourly.sql"
    )
).createOrReplaceTempView(HALF_HOURLY_VIEW)

daily_sql = load_sql(
    "02_renewable_performance_daily.sql"
).replace(
    HALF_HOURLY_TABLE,
    HALF_HOURLY_VIEW,
)

spark.sql(
    daily_sql
).createOrReplaceTempView(DAILY_VIEW)

spark.sql(
    load_sql(
        "03_project_capacity_summary.sql"
    )
).createOrReplaceTempView(CAPACITY_VIEW)

print("All three Gold models staged.")


# COMMAND ----------
# 4. Reusable validation function

def validate_summary(
    query: str,
    expected: dict[str, int],
) -> None:

    results = spark.sql(
        query
    ).collect()[0].asDict()

    failed = []

    for name, expected_value in expected.items():

        actual = results[name]

        passed = actual == expected_value

        if not passed:
            failed.append(name)

        status = "PASS" if passed else "FAIL"

        print(
            f"[{status}] {name} | "
            f"expected={expected_value:,} | "
            f"actual={actual}"
        )

    print("-" * 65)

    print(
        f"Checks passed: "
        f"{len(expected) - len(failed)}/{len(expected)}"
    )

    if failed:
        raise ValueError(
            "Gold validation failed: "
            + ", ".join(failed)
        )


# COMMAND ----------
# 5. Define Gold validation checks

def validate_gold(
    half_hourly: str,
    daily: str,
    capacity: str,
) -> None:

    print("\nHALF-HOURLY PERFORMANCE VALIDATION")

    validate_summary(
        query=f"""
            SELECT
                COUNT(*) AS total_records,

                COUNT(
                    DISTINCT STRUCT(
                        settlement_time,
                        technology
                    )
                ) AS unique_business_keys,

                COUNT(DISTINCT technology)
                    AS technologies,

                COUNT_IF(generation_available)
                    AS available_generation,

                COUNT_IF(price_available)
                    AS available_prices,

                COUNT_IF(weather_available)
                    AS available_weather,

                COUNT_IF(
                    NOT (
                        valuation_available
                        <=> (
                            generation_available
                            AND price_available
                        )
                    )

                    OR NOT (
                        valuation_available
                        <=> (
                            indicative_market_value_gbp
                            IS NOT NULL
                        )
                    )

                    OR NOT (
                        valuation_available
                        <=> (
                            priced_generation_mwh
                            IS NOT NULL
                        )
                    )

                    OR NOT (
                        generation_available
                        <=> (
                            generation_mwh IS NOT NULL
                        )
                    )

                    OR NOT (
                        price_available
                        <=> (
                            benchmark_price_gbp_mwh
                            IS NOT NULL
                        )
                    )
                ) AS invalid_availability_flags,

                COUNT_IF(
                    valuation_available
                    AND NOT (
                        indicative_market_value_gbp
                        <=> CAST(
                            generation_mwh
                            * benchmark_price_gbp_mwh
                            AS DECIMAL(28, 8)
                        )
                    )
                ) AS invalid_valuations

            FROM {half_hourly}
        """,

        expected={
            "total_records": EXPECTED_HALF_HOURLY,
            "unique_business_keys": EXPECTED_HALF_HOURLY,
            "technologies": 3,
            "available_generation": EXPECTED_GENERATION_AVAILABLE,
            "available_prices": EXPECTED_PRICE_AVAILABLE,
            "available_weather": EXPECTED_WEATHER_AVAILABLE,
            "invalid_availability_flags": 0,
            "invalid_valuations": 0,
        },
    )

    print("\nDAILY PERFORMANCE VALIDATION")

    validate_summary(
        query=f"""
            SELECT
                COUNT(*) AS daily_records,

                COUNT(
                    DISTINCT STRUCT(
                        settlement_date,
                        technology
                    )
                ) AS unique_daily_keys,

                SUM(expected_periods)
                    AS reconciled_periods,

                SUM(observed_generation_periods)
                    AS reconciled_generation,

                SUM(available_price_periods)
                    AS reconciled_prices,

                SUM(available_weather_periods)
                    AS reconciled_weather,

                COUNT_IF(
                    expected_periods NOT IN (46, 48, 50)

                    OR NOT (
                        generation_coverage_pct
                        BETWEEN 0 AND 100
                    )

                    OR NOT (
                        price_coverage_pct
                        BETWEEN 0 AND 100
                    )

                    OR NOT (
                        weather_coverage_pct
                        BETWEEN 0 AND 100
                    )

                    OR NOT (
                        valuation_coverage_pct
                        BETWEEN 0 AND 100
                    )

                    OR valued_generation_periods
                        > observed_generation_periods

                    OR valued_generation_periods
                        > available_price_periods

                ) AS invalid_daily_metrics

            FROM {daily}
        """,

        expected={
            "daily_records": EXPECTED_DAILY,
            "unique_daily_keys": EXPECTED_DAILY,
            "reconciled_periods": EXPECTED_HALF_HOURLY,
            "reconciled_generation": EXPECTED_GENERATION_AVAILABLE,
            "reconciled_prices": EXPECTED_PRICE_AVAILABLE,
            "reconciled_weather": EXPECTED_WEATHER_AVAILABLE,
            "invalid_daily_metrics": 0,
        },
    )

    print("\nDAILY METRIC RECONCILIATION")

    validate_summary(
        query=f"""
            WITH interval_totals AS (

                SELECT
                    SUM(generation_mwh)
                        AS generation_mwh,

                    SUM(priced_generation_mwh)
                        AS priced_mwh,

                    SUM(indicative_market_value_gbp)
                        AS market_value

                FROM {half_hourly}

            ),

            daily_totals AS (

                SELECT
                    SUM(observed_generation_mwh)
                        AS generation_mwh,

                    SUM(priced_generation_mwh)
                        AS priced_mwh,

                    SUM(indicative_market_value_gbp)
                        AS market_value

                FROM {daily}

            )

            SELECT
                CASE
                    WHEN i.generation_mwh
                        <=> d.generation_mwh
                    THEN 0 ELSE 1
                END AS generation_mismatches,

                CASE
                    WHEN i.priced_mwh
                        <=> d.priced_mwh
                    THEN 0 ELSE 1
                END AS priced_generation_mismatches,

                CASE
                    WHEN i.market_value
                        <=> d.market_value
                    THEN 0 ELSE 1
                END AS market_value_mismatches

            FROM interval_totals AS i
            CROSS JOIN daily_totals AS d
        """,

        expected={
            "generation_mismatches": 0,
            "priced_generation_mismatches": 0,
            "market_value_mismatches": 0,
        },
    )

    print("\nPROJECT CAPACITY VALIDATION")

    validate_summary(
        query=f"""
            SELECT
                SUM(project_count)
                    AS total_projects,

                COUNT_IF(
                    project_count != (
                        projects_with_valid_capacity
                        + projects_without_valid_capacity
                    )
                ) AS invalid_project_counts,

                COUNT_IF(
                    known_capacity_mw < 0
                ) AS invalid_capacity

            FROM {capacity}
        """,

        expected={
            "total_projects": EXPECTED_PROJECTS,
            "invalid_project_counts": 0,
            "invalid_capacity": 0,
        },
    )

    validate_summary(
        query=f"""
            WITH silver_total AS (

                SELECT
                    SUM(
                        CASE
                            WHEN capacity_quality_status = 'valid'
                            THEN capacity_mw
                        END
                    ) AS capacity_mw

                FROM greengrid.silver.repd_projects

            ),

            gold_total AS (

                SELECT
                    SUM(known_capacity_mw)
                        AS capacity_mw

                FROM {capacity}

            )

            SELECT
                CASE
                    WHEN s.capacity_mw <=> g.capacity_mw
                    THEN 0 ELSE 1
                END AS capacity_mismatches

            FROM silver_total AS s
            CROSS JOIN gold_total AS g
        """,

        expected={
            "capacity_mismatches": 0,
        },
    )


# COMMAND ----------
# 6. Validate staged models

print("=" * 65)
print("GREENGRID STAGED GOLD VALIDATION")
print("=" * 65)

validate_gold(
    half_hourly=HALF_HOURLY_VIEW,
    daily=DAILY_VIEW,
    capacity=CAPACITY_VIEW,
)


# COMMAND ----------
# 7. Publish validated Gold tables

models = [
    (HALF_HOURLY_TABLE, HALF_HOURLY_VIEW),
    (DAILY_TABLE, DAILY_VIEW),
    (CAPACITY_TABLE, CAPACITY_VIEW),
]

for table, view in models:

    spark.sql(
        f"""
        CREATE OR REPLACE TABLE {table}
        USING DELTA
        AS
        SELECT *
        FROM {view}
        """
    )

    print(f"Published: {table}")


# COMMAND ----------
# 8. Validate persisted tables

print("=" * 65)
print("GREENGRID PERSISTED GOLD VALIDATION")
print("=" * 65)

validate_gold(
    half_hourly=HALF_HOURLY_TABLE,
    daily=DAILY_TABLE,
    capacity=CAPACITY_TABLE,
)


# COMMAND ----------
# 9. Final summary

half_hourly_count = spark.table(
    HALF_HOURLY_TABLE
).count()

daily_count = spark.table(
    DAILY_TABLE
).count()

capacity_count = spark.table(
    CAPACITY_TABLE
).count()

print("=" * 65)
print("GREENGRID GOLD ANALYTICAL MODELLING")
print("=" * 65)

print(f"Half-hourly records: {half_hourly_count:,}")
print(f"Daily performance records: {daily_count:,}")
print(f"Capacity summary records: {capacity_count:,}")

print("Business key validation: passed")
print("Cross-source integration: passed")
print("Daily metric reconciliation: passed")
print("Project capacity reconciliation: passed")

print("-" * 65)
print("GOLD ANALYTICAL MODELLING PASSED")
print("=" * 65)


# COMMAND ----------
# 10. Preview decision-ready output

display(
    spark.table(DAILY_TABLE)
    .orderBy("settlement_date", "technology")
    .limit(15)
)

display(
    spark.table(CAPACITY_TABLE)
    .orderBy(
        "technology",
        "country",
        "development_status",
    )
    .limit(15)
)