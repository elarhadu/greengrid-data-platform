SELECT
    COALESCE(technology, 'Unknown')
        AS technology,

    COALESCE(country, 'Unknown')
        AS country,

    COALESCE(development_status_short, 'Unknown')
        AS development_status,

    COUNT(*) AS project_count,

    COUNT_IF(
        capacity_quality_status = 'valid'
        AND capacity_mw IS NOT NULL
    ) AS projects_with_valid_capacity,

    COUNT(*) - COUNT_IF(
        capacity_quality_status = 'valid'
        AND capacity_mw IS NOT NULL
    ) AS projects_without_valid_capacity,

    SUM(
        CASE
            WHEN capacity_quality_status = 'valid'
            THEN capacity_mw
        END
    ) AS known_capacity_mw,

    CURRENT_TIMESTAMP() AS gold_processed_at_utc

FROM greengrid.silver.repd_projects

GROUP BY
    COALESCE(technology, 'Unknown'),
    COALESCE(country, 'Unknown'),
    COALESCE(development_status_short, 'Unknown')