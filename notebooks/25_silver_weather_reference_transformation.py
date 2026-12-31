# Databricks notebook source
# pyright: reportUndefinedVariable=false

from pathlib import Path


# COMMAND ----------
# 1. Configuration

spark.conf.set("spark.sql.session.timeZone", "UTC")

LOCATIONS_TABLE = "greengrid.silver.weather_locations"
MAPPING_TABLE = "greengrid.silver.project_cluster_mapping"
REPD_TABLE = "greengrid.silver.repd_projects"

LOCATIONS_VIEW = "staged_weather_locations"
MAPPING_VIEW = "staged_project_cluster_mapping"

EXPECTED_LOCATIONS = 50
EXPECTED_PROJECTS = 2065
EXPECTED_TECHNOLOGIES = 3

CAPACITY_TOLERANCE = 0.00001
WEIGHT_TOLERANCE = 0.00000001


# COMMAND ----------
# 2. Locate SQL transformation files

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
            / "02_weather_locations_silver.sql"
        ).is_file()
    ),
    None,
)

if project_root is None:
    raise FileNotFoundError(
        "Could not locate the project SQL directory."
    )

sql_directory = (
    project_root / "sql" / "transformations"
)

locations_sql = (
    sql_directory
    / "02_weather_locations_silver.sql"
).read_text(encoding="utf-8")

mapping_sql = (
    sql_directory
    / "03_project_cluster_mapping_silver.sql"
).read_text(encoding="utf-8")

print(f"Project root: {project_root}")


# COMMAND ----------
# 3. Stage transformed records

locations_df = spark.sql(locations_sql)
mapping_df = spark.sql(mapping_sql)

locations_df.createOrReplaceTempView(
    LOCATIONS_VIEW
)

mapping_df.createOrReplaceTempView(
    MAPPING_VIEW
)

print("Weather reference transformations staged.")


# COMMAND ----------
# 4. Define reusable validation checks

def validate_reference_tables(
    locations: str,
    mapping: str,
) -> None:

    checks = [

        (
            "Expected weather location count",
            f"""
            SELECT COUNT(*)
            FROM {locations}
            """,
            EXPECTED_LOCATIONS,
        ),

        (
            "Unique cluster identifiers",
            f"""
            SELECT COUNT(DISTINCT cluster_id)
            FROM {locations}
            """,
            EXPECTED_LOCATIONS,
        ),

        (
            "Expected project mapping count",
            f"""
            SELECT COUNT(*)
            FROM {mapping}
            """,
            EXPECTED_PROJECTS,
        ),

        (
            "Unique mapped project identifiers",
            f"""
            SELECT COUNT(DISTINCT project_id)
            FROM {mapping}
            """,
            EXPECTED_PROJECTS,
        ),

        (
            "Expected technology count",
            f"""
            SELECT COUNT(DISTINCT technology)
            FROM {locations}
            """,
            EXPECTED_TECHNOLOGIES,
        ),

        (
            "Valid technology cluster distribution",
            f"""
            SELECT COUNT(*)
            FROM (
                SELECT
                    technology,
                    COUNT(*) AS cluster_count
                FROM {locations}
                GROUP BY technology
            )
            WHERE NOT (
                (technology = 'Solar Photovoltaics'
                    AND cluster_count = 20)
                OR
                (technology = 'Wind Onshore'
                    AND cluster_count = 20)
                OR
                (technology = 'Wind Offshore'
                    AND cluster_count = 10)
            )
            """,
            0,
        ),

        (
            "Valid location attributes",
            f"""
            SELECT COUNT(*)
            FROM {locations}
            WHERE NOT COALESCE(
                cluster_id IS NOT NULL
                AND technology IS NOT NULL
                AND representative_project_id IS NOT NULL
                AND latitude BETWEEN -90 AND 90
                AND longitude BETWEEN -180 AND 180
                AND project_count > 0
                AND cluster_capacity_mw > 0
                AND technology_capacity_weight > 0
                AND technology_capacity_weight <= 1,
                FALSE
            )
            """,
            0,
        ),

        (
            "Valid location distance metrics",
            f"""
            SELECT COUNT(*)
            FROM {locations}
            WHERE NOT COALESCE(
                mean_distance_km >= 0
                AND weighted_mean_distance_km >= 0
                AND max_distance_km >= mean_distance_km
                AND max_distance_km >= weighted_mean_distance_km
                AND max_distance_km < CAST('Infinity' AS DOUBLE),
                FALSE
            )
            """,
            0,
        ),

        (
            "Valid project mapping attributes",
            f"""
            SELECT COUNT(*)
            FROM {mapping}
            WHERE NOT COALESCE(
                project_id IS NOT NULL
                AND cluster_id IS NOT NULL
                AND technology IS NOT NULL
                AND representative_project_id IS NOT NULL
                AND capacity_mw > 0
                AND latitude BETWEEN -90 AND 90
                AND longitude BETWEEN -180 AND 180
                AND distance_to_representative_km >= 0
                AND distance_to_representative_km
                    < CAST('Infinity' AS DOUBLE)
                AND operational_date <= DATE '2025-01-01',
                FALSE
            )
            """,
            0,
        ),

        (
            "All mapped projects exist in Silver REPD",
            f"""
            SELECT COUNT(*)
            FROM {mapping} AS m
            LEFT JOIN {REPD_TABLE} AS r
                ON m.project_id = r.project_id
            WHERE r.project_id IS NULL
            """,
            0,
        ),

        (
            "All mapped clusters exist",
            f"""
            SELECT COUNT(*)
            FROM {mapping} AS m
            LEFT JOIN {locations} AS w
                ON m.cluster_id = w.cluster_id
            WHERE w.cluster_id IS NULL
            """,
            0,
        ),

        (
            "Project and REPD technology consistency",
            f"""
            SELECT COUNT(*)
            FROM {mapping} AS m
            INNER JOIN {REPD_TABLE} AS r
                ON m.project_id = r.project_id
            WHERE NOT (m.technology <=> r.technology)
            """,
            0,
        ),

        (
            "Project and REPD capacity consistency",
            f"""
            SELECT COUNT(*)
            FROM {mapping} AS m
            INNER JOIN {REPD_TABLE} AS r
                ON m.project_id = r.project_id
            WHERE r.capacity_mw IS NULL
                OR ABS(
                    m.capacity_mw - r.capacity_mw
                ) > {CAPACITY_TOLERANCE}
            """,
            0,
        ),

        (
            "Cluster technology and representative consistency",
            f"""
            SELECT COUNT(*)
            FROM {mapping} AS m
            INNER JOIN {locations} AS w
                ON m.cluster_id = w.cluster_id
            WHERE NOT (m.technology <=> w.technology)
                OR NOT (
                    m.representative_project_id
                    <=> w.representative_project_id
                )
            """,
            0,
        ),

        (
            "Representative projects belong to their clusters",
            f"""
            SELECT COUNT(*)
            FROM {locations} AS w
            LEFT JOIN {mapping} AS m
                ON w.representative_project_id = m.project_id
                AND w.cluster_id = m.cluster_id
            WHERE m.project_id IS NULL
            """,
            0,
        ),

        (
            "Cluster project count reconciliation",
            f"""
            WITH mapped_counts AS (
                SELECT
                    cluster_id,
                    COUNT(*) AS mapped_projects
                FROM {mapping}
                GROUP BY cluster_id
            )
            SELECT COUNT(*)
            FROM {locations} AS w
            LEFT JOIN mapped_counts AS m
                ON w.cluster_id = m.cluster_id
            WHERE m.mapped_projects IS NULL
                OR w.project_count != m.mapped_projects
            """,
            0,
        ),

        (
            "Cluster capacity reconciliation",
            f"""
            WITH mapped_capacity AS (
                SELECT
                    cluster_id,
                    SUM(capacity_mw) AS total_capacity_mw
                FROM {mapping}
                GROUP BY cluster_id
            )
            SELECT COUNT(*)
            FROM {locations} AS w
            LEFT JOIN mapped_capacity AS m
                ON w.cluster_id = m.cluster_id
            WHERE m.total_capacity_mw IS NULL
                OR ABS(
                    w.cluster_capacity_mw
                    - m.total_capacity_mw
                ) > {CAPACITY_TOLERANCE}
            """,
            0,
        ),

        (
            "Technology capacity weights sum to one",
            f"""
            SELECT COUNT(*)
            FROM (
                SELECT
                    technology,
                    SUM(technology_capacity_weight) AS total_weight
                FROM {locations}
                GROUP BY technology
            )
            WHERE ABS(total_weight - 1.0)
                > {WEIGHT_TOLERANCE}
            """,
            0,
        ),

        (
            "Individual capacity weights are accurate",
            f"""
            WITH capacity_totals AS (
                SELECT
                    *,
                    SUM(cluster_capacity_mw) OVER (
                        PARTITION BY technology
                    ) AS technology_capacity_mw
                FROM {locations}
            )
            SELECT COUNT(*)
            FROM capacity_totals
            WHERE ABS(
                technology_capacity_weight
                - (
                    cluster_capacity_mw
                    / NULLIF(technology_capacity_mw, 0)
                )
            ) > {WEIGHT_TOLERANCE}
            """,
            0,
        ),

        (
            "Weather location source lineage preserved",
            f"""
            SELECT COUNT(*)
            FROM {locations}
            WHERE source_file IS NULL
                OR source_sha256 IS NULL
                OR source_row_number IS NULL
                OR audit_batch_id IS NULL
                OR audit_run_id IS NULL
            """,
            0,
        ),

        (
            "Project mapping source lineage preserved",
            f"""
            SELECT COUNT(*)
            FROM {mapping}
            WHERE source_file IS NULL
                OR source_sha256 IS NULL
                OR source_row_number IS NULL
                OR audit_batch_id IS NULL
                OR audit_run_id IS NULL
            """,
            0,
        ),
    ]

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
            f"expected={expected:,} | "
            f"actual={actual}"
        )

    print("-" * 65)

    print(
        f"Checks passed: "
        f"{passed_count}/{len(checks)}"
    )

    if failed_checks:

        raise ValueError(
            "Weather reference validation failed: "
            + ", ".join(failed_checks)
        )


# COMMAND ----------
# 5. Validate staged data before publishing

print("=" * 65)
print("GREENGRID SILVER WEATHER REFERENCE VALIDATION")
print("=" * 65)

validate_reference_tables(
    locations=LOCATIONS_VIEW,
    mapping=MAPPING_VIEW,
)

print("All staged reference checks passed.")


# COMMAND ----------
# 6. Publish managed Delta tables

spark.sql(
    f"""
    CREATE OR REPLACE TABLE {LOCATIONS_TABLE}
    USING DELTA
    AS
    SELECT *
    FROM {LOCATIONS_VIEW}
    """
)

print(f"Published: {LOCATIONS_TABLE}")

spark.sql(
    f"""
    CREATE OR REPLACE TABLE {MAPPING_TABLE}
    USING DELTA
    AS
    SELECT *
    FROM {MAPPING_VIEW}
    """
)

print(f"Published: {MAPPING_TABLE}")


# COMMAND ----------
# 7. Independently validate persisted tables

print("=" * 65)
print("PERSISTED SILVER REFERENCE VALIDATION")
print("=" * 65)

validate_reference_tables(
    locations=LOCATIONS_TABLE,
    mapping=MAPPING_TABLE,
)


# COMMAND ----------
# 8. Final transformation summary

location_count = spark.table(
    LOCATIONS_TABLE
).count()

mapping_count = spark.table(
    MAPPING_TABLE
).count()

print("=" * 65)
print("GREENGRID SILVER WEATHER REFERENCE TRANSFORMATION")
print("=" * 65)

print(f"Weather locations: {location_count:,}")
print(f"Mapped projects: {mapping_count:,}")
print("Source lineage: preserved")
print("Referential integrity: passed")
print("Capacity reconciliation: passed")
print("Capacity weight validation: passed")

print("-" * 65)
print("SILVER WEATHER REFERENCE TRANSFORMATION PASSED")
print("=" * 65)


# COMMAND ----------
# 9. Preview Silver tables

display(
    spark.table(LOCATIONS_TABLE)
    .select(
        "cluster_id",
        "technology",
        "representative_site_name",
        "project_count",
        "cluster_capacity_mw",
        "technology_capacity_weight",
    )
    .orderBy("cluster_id")
)

display(
    spark.table(MAPPING_TABLE)
    .select(
        "project_id",
        "site_name",
        "technology",
        "capacity_mw",
        "cluster_id",
        "distance_to_representative_km",
    )
    .orderBy("cluster_id", "project_id")
    .limit(10)
)