# Databricks notebook source
# pyright: reportUndefinedVariable=false

from pathlib import Path


# COMMAND ----------
# 1. Configuration

spark.conf.set("spark.sql.session.timeZone", "UTC")

SILVER_TABLE = "greengrid.silver.weather_observations"
LOCATIONS_TABLE = "greengrid.silver.weather_locations"

TYPED_VIEW = "staged_weather_typed"
RANKED_VIEW = "staged_weather_ranked"
SILVER_VIEW = "staged_weather_silver"

EXPECTED_RAW_RECORDS = 883200
EXPECTED_SILVER_RECORDS = 866400
EXPECTED_EXCESS_RECORDS = 16800
EXPECTED_LOCATIONS = 50
EXPECTED_BATCHES = 1350
EXPECTED_HOURS_PER_LOCATION = 17328
EXPECTED_MEASUREMENTS = 7797600

HISTORICAL_START = "2025-01-01 00:00:00"
HISTORICAL_END = "2026-12-23 23:00:00"


# COMMAND ----------
# 2. Locate and execute transformation SQL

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
            / "06_weather_observations_silver.sql"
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
    / "06_weather_observations_silver.sql"
)

transformation_sql = sql_path.read_text(
    encoding="utf-8"
)

spark.sql(
    transformation_sql
).createOrReplaceTempView(TYPED_VIEW)


# COMMAND ----------
# 3. Reusable validation function

def validate_summary(
    query: str,
    expected: dict[str, int],
) -> None:

    actual = spark.sql(
        query
    ).collect()[0].asDict()

    failed_checks = []

    for name, expected_value in expected.items():

        actual_value = actual[name]

        passed = actual_value == expected_value

        if not passed:
            failed_checks.append(name)

        status = "PASS" if passed else "FAIL"

        print(
            f"[{status}] {name} | "
            f"expected={expected_value:,} | "
            f"actual={actual_value}"
        )

    print("-" * 65)

    passed_count = (
        len(expected) - len(failed_checks)
    )

    print(
        f"Checks passed: "
        f"{passed_count}/{len(expected)}"
    )

    if failed_checks:

        raise ValueError(
            "Validation failed: "
            + ", ".join(failed_checks)
        )


# COMMAND ----------
# 4. Validate typed weather records

print("=" * 65)
print("TYPED WEATHER SOURCE VALIDATION")
print("=" * 65)

validate_summary(
    query=f"""
        SELECT
            COUNT(*) AS raw_records,

            COUNT(
                DISTINCT STRUCT(
                    w.cluster_id,
                    w.observation_time
                )
            ) AS unique_business_keys,

            COUNT(DISTINCT w.source_file)
                AS source_batches,

            COUNT_IF(
                NOT COALESCE(
                    w.cluster_id IS NOT NULL
                    AND w.technology IS NOT NULL

                    AND w.observation_time BETWEEN
                        TIMESTAMP '{HISTORICAL_START}'
                        AND TIMESTAMP '{HISTORICAL_END}'

                    AND w.observation_time =
                        DATE_TRUNC(
                            'HOUR',
                            w.observation_time
                        )

                    AND ABS(w.temperature_c)
                        < CAST('Infinity' AS DOUBLE)

                    AND w.precipitation_mm >= 0
                    AND w.precipitation_mm
                        < CAST('Infinity' AS DOUBLE)

                    AND w.cloud_cover_pct
                        BETWEEN 0 AND 100

                    AND w.wind_speed_10m_ms >= 0
                    AND w.wind_speed_10m_ms
                        < CAST('Infinity' AS DOUBLE)

                    AND w.wind_speed_100m_ms >= 0
                    AND w.wind_speed_100m_ms
                        < CAST('Infinity' AS DOUBLE)

                    AND w.wind_direction_100m_deg
                        BETWEEN 0 AND 360

                    AND w.shortwave_radiation_wm2 >= 0
                    AND w.shortwave_radiation_wm2
                        < CAST('Infinity' AS DOUBLE)

                    AND w.direct_radiation_wm2 >= 0
                    AND w.direct_radiation_wm2
                        < CAST('Infinity' AS DOUBLE)

                    AND w.diffuse_radiation_wm2 >= 0
                    AND w.diffuse_radiation_wm2
                        < CAST('Infinity' AS DOUBLE),

                    FALSE
                )
            ) AS invalid_observations,

            COUNT_IF(
                w.source_file IS NULL
                OR w.source_sha256 IS NULL
                OR w.source_row_number IS NULL
                OR w.source_ingested_at_utc IS NULL
                OR w.audit_batch_id IS NULL
                OR w.audit_run_id IS NULL
            ) AS invalid_lineage,

            COUNT_IF(
                l.cluster_id IS NULL
                OR NOT (
                    w.technology <=> l.technology
                )
            ) AS invalid_location_references

        FROM {TYPED_VIEW} AS w

        LEFT JOIN {LOCATIONS_TABLE} AS l
            ON w.cluster_id = l.cluster_id
    """,

    expected={
        "raw_records": EXPECTED_RAW_RECORDS,
        "unique_business_keys": EXPECTED_SILVER_RECORDS,
        "source_batches": EXPECTED_BATCHES,
        "invalid_observations": 0,
        "invalid_lineage": 0,
        "invalid_location_references": 0,
    },
)


# COMMAND ----------
# 5. Rank overlapping source observations

spark.sql(
    f"""
    CREATE OR REPLACE TEMP VIEW {RANKED_VIEW}
    AS

    SELECT
        *,

        COUNT(*) OVER (
            PARTITION BY
                cluster_id,
                observation_time
        ) AS source_version_count,

        DENSE_RANK() OVER (
            PARTITION BY
                cluster_id,
                observation_time
            ORDER BY source_ingested_at_utc DESC
        ) AS latest_rank,

        ROW_NUMBER() OVER (
            PARTITION BY
                cluster_id,
                observation_time
            ORDER BY
                source_ingested_at_utc DESC,
                source_file,
                source_sha256,
                source_row_number
        ) AS selection_rank

    FROM {TYPED_VIEW}
    """
)


# COMMAND ----------
# 6. Check for ambiguous latest versions

print("=" * 65)
print("WEATHER VERSION RESOLUTION VALIDATION")
print("=" * 65)

validate_summary(
    query=f"""
        SELECT
            COUNT(*) AS ambiguous_latest_keys

        FROM (
            SELECT
                cluster_id,
                observation_time

            FROM {RANKED_VIEW}

            WHERE latest_rank = 1

            GROUP BY
                cluster_id,
                observation_time

            HAVING COUNT(
                DISTINCT STRUCT(
                    technology,
                    temperature_c,
                    precipitation_mm,
                    cloud_cover_pct,
                    wind_speed_10m_ms,
                    wind_speed_100m_ms,
                    wind_direction_100m_deg,
                    shortwave_radiation_wm2,
                    direct_radiation_wm2,
                    diffuse_radiation_wm2
                )
            ) > 1
        )
    """,

    expected={
        "ambiguous_latest_keys": 0,
    },
)


# COMMAND ----------
# 7. Select final Silver observations

spark.sql(
    f"""
    CREATE OR REPLACE TEMP VIEW {SILVER_VIEW}
    AS

    SELECT
        cluster_id,
        technology,

        observation_time,

        CAST(observation_time AS DATE)
            AS observation_date_utc,

        HOUR(observation_time)
            AS observation_hour_utc,

        temperature_c,
        precipitation_mm,
        cloud_cover_pct,

        wind_speed_10m_ms,
        wind_speed_100m_ms,
        wind_direction_100m_deg,

        shortwave_radiation_wm2,
        direct_radiation_wm2,
        diffuse_radiation_wm2,

        source_version_count,

        source_file,
        source_sha256,
        source_row_number,
        source_ingested_at_utc,
        bronze_ingested_at_utc,
        audit_batch_id,
        audit_run_id,

        CURRENT_TIMESTAMP()
            AS silver_processed_at_utc

    FROM {RANKED_VIEW}

    WHERE selection_rank = 1
    """
)


# COMMAND ----------
# 8. Validate Silver observations

def validate_weather(table: str) -> None:

    validate_summary(
        query=f"""
            SELECT
                COUNT(*) AS silver_records,

                COUNT(
                    DISTINCT STRUCT(
                        cluster_id,
                        observation_time
                    )
                ) AS unique_business_keys,

                COUNT(DISTINCT cluster_id)
                    AS unique_clusters,

                SUM(source_version_count)
                    AS reconciled_source_records,

                SUM(source_version_count - 1)
                    AS excess_source_records,

                COUNT(temperature_c)
                    + COUNT(precipitation_mm)
                    + COUNT(cloud_cover_pct)
                    + COUNT(wind_speed_10m_ms)
                    + COUNT(wind_speed_100m_ms)
                    + COUNT(wind_direction_100m_deg)
                    + COUNT(shortwave_radiation_wm2)
                    + COUNT(direct_radiation_wm2)
                    + COUNT(diffuse_radiation_wm2)
                    AS total_measurements

            FROM {table}
        """,

        expected={
            "silver_records": EXPECTED_SILVER_RECORDS,
            "unique_business_keys": EXPECTED_SILVER_RECORDS,
            "unique_clusters": EXPECTED_LOCATIONS,
            "reconciled_source_records": EXPECTED_RAW_RECORDS,
            "excess_source_records": EXPECTED_EXCESS_RECORDS,
            "total_measurements": EXPECTED_MEASUREMENTS,
        },
    )

    # With unique, hour-aligned observations, the expected
    # count and matching boundaries establish completeness.

    validate_summary(
        query=f"""
            WITH cluster_coverage AS (

                SELECT
                    cluster_id,
                    COUNT(*) AS observation_count,

                    MIN(observation_time)
                        AS first_observation,

                    MAX(observation_time)
                        AS last_observation

                FROM {table}

                GROUP BY cluster_id

            )

            SELECT
                COUNT_IF(
                    c.cluster_id IS NULL

                    OR c.observation_count
                        != {EXPECTED_HOURS_PER_LOCATION}

                    OR c.first_observation
                        != TIMESTAMP '{HISTORICAL_START}'

                    OR c.last_observation
                        != TIMESTAMP '{HISTORICAL_END}'

                ) AS incomplete_clusters

            FROM {LOCATIONS_TABLE} AS l

            LEFT JOIN cluster_coverage AS c
                ON l.cluster_id = c.cluster_id
        """,

        expected={
            "incomplete_clusters": 0,
        },
    )


print("=" * 65)
print("STAGED WEATHER SILVER VALIDATION")
print("=" * 65)

validate_weather(SILVER_VIEW)


# COMMAND ----------
# 9. Publish managed Delta table

spark.sql(
    f"""
    CREATE OR REPLACE TABLE {SILVER_TABLE}
    USING DELTA
    AS
    SELECT *
    FROM {SILVER_VIEW}
    """
)

print(f"Published: {SILVER_TABLE}")


# COMMAND ----------
# 10. Validate persisted Silver observations

print("=" * 65)
print("PERSISTED WEATHER SILVER VALIDATION")
print("=" * 65)

validate_weather(SILVER_TABLE)


# COMMAND ----------
# 11. Transformation summary

raw_count = spark.table(TYPED_VIEW).count()

silver_count = spark.table(
    SILVER_TABLE
).count()

expected_count = (
    EXPECTED_LOCATIONS
    * EXPECTED_HOURS_PER_LOCATION
)

coverage_pct = (
    silver_count / expected_count * 100
)

print("=" * 65)
print("GREENGRID SILVER WEATHER TRANSFORMATION")
print("=" * 65)

print(f"Target table: {SILVER_TABLE}")
print(f"Bronze observations: {raw_count:,}")
print(f"Silver observations: {silver_count:,}")

print(
    f"Excess observations resolved: "
    f"{raw_count - silver_count:,}"
)

print(f"Weather clusters: {EXPECTED_LOCATIONS}")
print(f"Expected observations: {expected_count:,}")
print(f"Unique weather measurements: {silver_count * 9:,}")
print(f"Hourly coverage: {coverage_pct:.4f}%")

print("Location integrity: passed")
print("Measurement quality: passed")
print("Version resolution: passed")
print("Source lineage: preserved")

print("-" * 65)
print("SILVER WEATHER TRANSFORMATION PASSED")
print("=" * 65)


# COMMAND ----------
# 12. Preview weather observations

display(
    spark.table(SILVER_TABLE)
    .select(
        "cluster_id",
        "technology",
        "observation_time",
        "temperature_c",
        "wind_speed_100m_ms",
        "shortwave_radiation_wm2",
        "source_version_count",
    )
    .orderBy("cluster_id", "observation_time")
    .limit(15)
)