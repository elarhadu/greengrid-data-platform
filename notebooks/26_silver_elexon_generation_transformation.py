# Databricks notebook source
# pyright: reportUndefinedVariable=false

from pathlib import Path


# COMMAND ----------
# 1. Configuration

spark.conf.set("spark.sql.session.timeZone", "UTC")

SILVER_TABLE = "greengrid.silver.elexon_generation"

GAPS_TABLE = "greengrid.monitoring.elexon_generation_gaps"

TYPED_VIEW = "staged_elexon_typed"
LATEST_VIEW = "staged_elexon_latest"
SILVER_VIEW = "staged_elexon_silver"
GAPS_VIEW = "staged_elexon_gaps"

EXPECTED_RAW_RECORDS = 109512
EXPECTED_SILVER_RECORDS = 102897
EXPECTED_RECORDS_PER_TECHNOLOGY = 34299

EXPECTED_TIED_KEYS = 2250

EXPECTED_MISSING_RECORDS = 2160
EXPECTED_MISSING_PER_TECHNOLOGY = 720


# COMMAND ----------
# 2. Locate and execute typed transformation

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
            / "04_elexon_generation_silver.sql"
        ).is_file()
    ),
    None,
)

if project_root is None:
    raise FileNotFoundError(
        "Could not locate the SQL transformation directory."
    )

sql_path = (
    project_root
    / "sql"
    / "transformations"
    / "04_elexon_generation_silver.sql"
)

transformation_sql = sql_path.read_text(
    encoding="utf-8"
)

typed_df = spark.sql(transformation_sql)

typed_df.createOrReplaceTempView(TYPED_VIEW)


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
# 4. Validate typed Bronze records

print("=" * 65)
print("ELEXON TYPED SOURCE VALIDATION")
print("=" * 65)

source_checks = [

    (
        "Expected Bronze records",
        f"""
        SELECT COUNT(*)
        FROM {TYPED_VIEW}
        """,
        EXPECTED_RAW_RECORDS,
    ),

    (
        "Valid required source attributes",
        f"""
        SELECT COUNT(*)
        FROM {TYPED_VIEW}
        WHERE NOT COALESCE(
            dataset = 'AGWS'
            AND document_id IS NOT NULL
            AND revision >= 1
            AND business_type IS NOT NULL
            AND technology_standardised IS NOT NULL
            AND generation_time IS NOT NULL
            AND publication_time IS NOT NULL
            AND settlement_date IS NOT NULL
            AND settlement_period BETWEEN 1 AND 50
            AND generation_mw >= 0
            AND publication_time >= generation_time,
            FALSE
        )
        """,
        0,
    ),

    (
        "Valid half-hour generation timestamps",
        f"""
        SELECT COUNT(*)
        FROM {TYPED_VIEW}
        WHERE MINUTE(generation_time) NOT IN (0, 30)
            OR generation_time != DATE_TRUNC(
                'MINUTE', generation_time
            )
        """,
        0,
    ),

    (
        "Source lineage preserved",
        f"""
        SELECT COUNT(*)
        FROM {TYPED_VIEW}
        WHERE source_file IS NULL
            OR source_sha256 IS NULL
            OR source_row_number IS NULL
            OR audit_batch_id IS NULL
            OR audit_run_id IS NULL
        """,
        0,
    ),

]

run_checks(source_checks)


# COMMAND ----------
# 5. Resolve document revisions and publications

spark.sql(
    f"""
    CREATE OR REPLACE TEMP VIEW {LATEST_VIEW}
    AS

    WITH document_versions AS (

        SELECT
            *,
            DENSE_RANK() OVER (
                PARTITION BY
                    generation_time,
                    technology,
                    document_id
                ORDER BY
                    revision DESC,
                    publication_time DESC
            ) AS document_rank

        FROM {TYPED_VIEW}

    ),

    publication_versions AS (

        SELECT
            *,
            DENSE_RANK() OVER (
                PARTITION BY
                    generation_time,
                    technology
                ORDER BY publication_time DESC
            ) AS publication_rank

        FROM document_versions

        WHERE document_rank = 1

    )

    SELECT *
    FROM publication_versions
    WHERE publication_rank = 1
    """
)


# COMMAND ----------
# 6. Validate latest-version selection

print("=" * 65)
print("ELEXON DOCUMENT RESOLUTION VALIDATION")
print("=" * 65)

resolution_checks = [

    (
        "Expected resolved business keys",
        f"""
        SELECT COUNT(
            DISTINCT STRUCT(generation_time, technology)
        )
        FROM {LATEST_VIEW}
        """,
        EXPECTED_SILVER_RECORDS,
    ),

    (
        "Expected tied latest business keys",
        f"""
        SELECT COUNT(*)
        FROM (
            SELECT
                generation_time,
                technology
            FROM {LATEST_VIEW}
            GROUP BY
                generation_time,
                technology
            HAVING COUNT(*) > 1
        )
        """,
        EXPECTED_TIED_KEYS,
    ),

    (
        "No ambiguous latest generation values",
        f"""
        SELECT COUNT(*)
        FROM (
            SELECT
                generation_time,
                technology
            FROM {LATEST_VIEW}
            GROUP BY
                generation_time,
                technology
            HAVING COUNT(
                DISTINCT STRUCT(
                    generation_mw,
                    settlement_date,
                    settlement_period,
                    business_type
                )
            ) > 1
        )
        """,
        0,
    ),

]

run_checks(resolution_checks)


# COMMAND ----------
# 7. Select deterministic Silver records

spark.sql(
    f"""
    CREATE OR REPLACE TEMP VIEW {SILVER_VIEW}
    AS

    WITH ranked_records AS (

        SELECT
            *,

            COUNT(*) OVER (
                PARTITION BY
                    generation_time,
                    technology
            ) AS latest_candidate_count,

            ROW_NUMBER() OVER (
                PARTITION BY
                    generation_time,
                    technology
                ORDER BY
                    document_id,
                    source_file,
                    source_sha256,
                    source_row_number
            ) AS selection_rank

        FROM {LATEST_VIEW}

    )

    SELECT
        dataset,
        document_id,
        revision,
        business_type,
        technology,
        technology_standardised,

        generation_time,
        publication_time,
        settlement_date,
        settlement_period,

        generation_mw,

        CAST(
            generation_mw * 0.5 AS DECIMAL(19, 7)
        ) AS generation_mwh,

        TIMESTAMPDIFF(
            SECOND,
            generation_time,
            publication_time
        ) / 60.0 AS publication_delay_minutes,

        latest_candidate_count,

        source_file,
        source_sha256,
        source_row_number,
        bronze_ingested_at_utc,
        audit_batch_id,
        audit_run_id,

        CURRENT_TIMESTAMP()
            AS silver_processed_at_utc

    FROM ranked_records

    WHERE selection_rank = 1
    """
)


# COMMAND ----------
# 8. Generate missing settlement period inventory

spark.sql(
    f"""
    CREATE OR REPLACE TEMP VIEW {GAPS_VIEW}
    AS

    WITH boundaries AS (

        SELECT
            MIN(generation_time) AS first_timestamp,
            MAX(generation_time) AS last_timestamp
        FROM {SILVER_VIEW}

    ),

    expected_calendar AS (

        SELECT EXPLODE(
            SEQUENCE(
                first_timestamp,
                last_timestamp,
                INTERVAL 30 MINUTES
            )
        ) AS generation_time

        FROM boundaries

    ),

    technologies AS (

        SELECT DISTINCT
            technology,
            technology_standardised
        FROM {SILVER_VIEW}

    ),

    missing_periods AS (

        SELECT
            c.generation_time,
            t.technology,
            t.technology_standardised

        FROM expected_calendar AS c

        CROSS JOIN technologies AS t

        LEFT ANTI JOIN {SILVER_VIEW} AS g
            ON c.generation_time = g.generation_time
            AND t.technology = g.technology

    ),

    local_dates AS (

        SELECT
            *,

            CAST(
                FROM_UTC_TIMESTAMP(
                    generation_time,
                    'Europe/London'
                ) AS DATE
            ) AS settlement_date

        FROM missing_periods

    )

    SELECT
        generation_time,
        technology,
        technology_standardised,
        settlement_date,

        CAST(
            TIMESTAMPDIFF(
                MINUTE,
                TO_UTC_TIMESTAMP(
                    CAST(settlement_date AS TIMESTAMP),
                    'Europe/London'
                ),
                generation_time
            ) / 30 AS INT
        ) + 1 AS settlement_period,

        'missing_from_collected_data'
            AS gap_status,

        CURRENT_TIMESTAMP()
            AS detected_at_utc

    FROM local_dates
    """
)


# COMMAND ----------
# 9. Validate Silver output and coverage gaps

def validate_outputs(
    generation_table: str,
    gaps_table: str,
) -> None:

    checks = [

        (
            "Expected Silver generation records",
            f"""
            SELECT COUNT(*)
            FROM {generation_table}
            """,
            EXPECTED_SILVER_RECORDS,
        ),

        (
            "Unique generation business keys",
            f"""
            SELECT COUNT(
                DISTINCT STRUCT(
                    generation_time,
                    technology
                )
            )
            FROM {generation_table}
            """,
            EXPECTED_SILVER_RECORDS,
        ),

        (
            "Expected generation technology count",
            f"""
            SELECT COUNT(DISTINCT technology)
            FROM {generation_table}
            """,
            3,
        ),

        (
            "Expected records per technology",
            f"""
            SELECT COUNT(*)
            FROM (
                SELECT
                    technology,
                    COUNT(*) AS record_count
                FROM {generation_table}
                GROUP BY technology
            )
            WHERE record_count
                != {EXPECTED_RECORDS_PER_TECHNOLOGY}
            """,
            0,
        ),

        (
            "Valid settlement dates",
            f"""
            SELECT COUNT(*)
            FROM {generation_table}
            WHERE settlement_date != CAST(
                FROM_UTC_TIMESTAMP(
                    generation_time,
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
            FROM {generation_table}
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
                        generation_time
                    ) / 30 AS INT
                ) + 1
            )
            """,
            0,
        ),

        (
            "Valid energy conversion",
            f"""
            SELECT COUNT(*)
            FROM {generation_table}
            WHERE generation_mwh IS NULL
                OR generation_mwh != generation_mw * 0.5
            """,
            0,
        ),

        (
            "Non-negative publication delay",
            f"""
            SELECT COUNT(*)
            FROM {generation_table}
            WHERE publication_delay_minutes IS NULL
                OR publication_delay_minutes < 0
            """,
            0,
        ),

        (
            "Expected coverage gaps",
            f"""
            SELECT COUNT(*)
            FROM {gaps_table}
            """,
            EXPECTED_MISSING_RECORDS,
        ),

        (
            "Expected coverage gaps per technology",
            f"""
            SELECT COUNT(*)
            FROM (
                SELECT
                    technology,
                    COUNT(*) AS missing_count
                FROM {gaps_table}
                GROUP BY technology
            )
            WHERE missing_count
                != {EXPECTED_MISSING_PER_TECHNOLOGY}
            """,
            0,
        ),

        (
            "Unique missing generation keys",
            f"""
            SELECT COUNT(
                DISTINCT STRUCT(
                    generation_time,
                    technology
                )
            )
            FROM {gaps_table}
            """,
            EXPECTED_MISSING_RECORDS,
        ),

        (
            "No overlap between observed and missing records",
            f"""
            SELECT COUNT(*)
            FROM {gaps_table} AS m
            INNER JOIN {generation_table} AS g
                ON m.generation_time = g.generation_time
                AND m.technology = g.technology
            """,
            0,
        ),

        (
            "Correct resolution of known solar revision",
            f"""
            SELECT COUNT(*)
            FROM {generation_table}
            WHERE generation_time =
                TIMESTAMP '2026-03-17 09:30:00'
                AND technology = 'Solar'
                AND generation_mw = 6943
            """,
            1,
        ),

    ]

    run_checks(checks)


print("=" * 65)
print("ELEXON STAGED SILVER VALIDATION")
print("=" * 65)

validate_outputs(
    generation_table=SILVER_VIEW,
    gaps_table=GAPS_VIEW,
)


# COMMAND ----------
# 10. Publish Delta tables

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

spark.sql(
    f"""
    CREATE OR REPLACE TABLE {GAPS_TABLE}
    USING DELTA
    AS
    SELECT *
    FROM {GAPS_VIEW}
    """
)

print(f"Published: {GAPS_TABLE}")


# COMMAND ----------
# 11. Validate persisted Delta tables

print("=" * 65)
print("ELEXON PERSISTED SILVER VALIDATION")
print("=" * 65)

validate_outputs(
    generation_table=SILVER_TABLE,
    gaps_table=GAPS_TABLE,
)


# COMMAND ----------
# 12. Final transformation summary

raw_count = spark.table(TYPED_VIEW).count()

silver_count = spark.table(
    SILVER_TABLE
).count()

missing_count = spark.table(
    GAPS_TABLE
).count()

expected_count = silver_count + missing_count

coverage_pct = (
    silver_count / expected_count * 100
)

print("=" * 65)
print("GREENGRID SILVER ELEXON GENERATION TRANSFORMATION")
print("=" * 65)

print(f"Target table: {SILVER_TABLE}")
print(f"Bronze records: {raw_count:,}")
print(f"Silver records: {silver_count:,}")
print(
    f"Excess source records resolved: "
    f"{raw_count - silver_count:,}"
)
print(f"Expected observations: {expected_count:,}")
print(f"Missing observations: {missing_count:,}")
print(f"Generation completeness: {coverage_pct:.4f}%")
print("Document revision resolution: passed")
print("Latest publication selection: passed")
print("Settlement period validation: passed")
print("Energy conversion validation: passed")

print("-" * 65)
print("SILVER ELEXON GENERATION TRANSFORMATION PASSED")
print("=" * 65)


# COMMAND ----------
# 13. Preview Silver generation data

display(
    spark.table(SILVER_TABLE)
    .select(
        "generation_time",
        "technology_standardised",
        "generation_mw",
        "generation_mwh",
        "settlement_date",
        "settlement_period",
        "publication_delay_minutes",
    )
    .orderBy("generation_time", "technology_standardised")
    .limit(15)
)


# COMMAND ----------
# 14. Preview missing settlement dates

display(
    spark.sql(
        f"""
        SELECT
            settlement_date,
            technology,
            COUNT(*) AS missing_periods
        FROM {GAPS_TABLE}
        GROUP BY
            settlement_date,
            technology
        ORDER BY
            settlement_date,
            technology
        """
    )
)