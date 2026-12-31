-- 1. Silver reference table inventory

SELECT
    'weather_locations' AS table_name,
    COUNT(*) AS total_records,
    COUNT(DISTINCT cluster_id) AS unique_keys
FROM greengrid.silver.weather_locations

UNION ALL

SELECT
    'project_cluster_mapping',
    COUNT(*),
    COUNT(DISTINCT project_id)
FROM greengrid.silver.project_cluster_mapping;


-- 2. Technology-level capacity summary

SELECT
    technology,
    COUNT(*) AS clusters,
    SUM(project_count) AS projects,
    ROUND(SUM(cluster_capacity_mw), 2) AS capacity_mw,
    ROUND(
        SUM(technology_capacity_weight),
        10
    ) AS capacity_weight
FROM greengrid.silver.weather_locations
GROUP BY technology
ORDER BY technology;


-- 3. Independent cluster reconciliation

WITH mapped_projects AS (
    SELECT
        cluster_id,
        COUNT(*) AS actual_projects,
        SUM(capacity_mw) AS actual_capacity_mw
    FROM greengrid.silver.project_cluster_mapping
    GROUP BY cluster_id
)

SELECT
    w.cluster_id,
    w.technology,
    w.project_count AS expected_projects,
    m.actual_projects,
    w.cluster_capacity_mw AS expected_capacity_mw,
    m.actual_capacity_mw,

    ROUND(
        w.cluster_capacity_mw - m.actual_capacity_mw,
        6
    ) AS capacity_difference_mw,

    CASE
        WHEN w.project_count = m.actual_projects
            AND ABS(
                w.cluster_capacity_mw - m.actual_capacity_mw
            ) <= 0.00001
        THEN 'PASS'
        ELSE 'FAIL'
    END AS reconciliation_status

FROM greengrid.silver.weather_locations AS w
LEFT JOIN mapped_projects AS m
    ON w.cluster_id = m.cluster_id

ORDER BY w.cluster_id;


-- 4. Projects missing from the REPD project register

SELECT m.project_id, m.site_name
FROM greengrid.silver.project_cluster_mapping AS m
LEFT JOIN greengrid.silver.repd_projects AS r
    ON m.project_id = r.project_id
WHERE r.project_id IS NULL;


-- 5. Projects with missing cluster references

SELECT m.project_id, m.cluster_id
FROM greengrid.silver.project_cluster_mapping AS m
LEFT JOIN greengrid.silver.weather_locations AS w
    ON m.cluster_id = w.cluster_id
WHERE w.cluster_id IS NULL;