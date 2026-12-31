-- 1. Weather location catalogue overview

SELECT
    COUNT(*) AS total_locations,
    COUNT(DISTINCT raw_record['cluster_id']) AS unique_clusters,
    COUNT(DISTINCT raw_record['technology']) AS technologies
FROM greengrid.bronze.weather_locations;


-- 2. Weather locations by technology

SELECT
    raw_record['technology'] AS technology,
    COUNT(*) AS cluster_count,
    SUM(
        TRY_CAST(raw_record['project_count'] AS BIGINT)
    ) AS mapped_projects,
    ROUND(
        SUM(
            TRY_CAST(
                raw_record['cluster_capacity_mw'] AS DOUBLE
            )
        ),
        2
    ) AS total_capacity_mw,
    ROUND(
        SUM(
            TRY_CAST(
                raw_record['technology_capacity_weight'] AS DOUBLE
            )
        ),
        10
    ) AS total_capacity_weight
FROM greengrid.bronze.weather_locations
GROUP BY raw_record['technology']
ORDER BY technology;


-- 3. Project cluster mapping overview

SELECT
    COUNT(*) AS total_mappings,
    COUNT(DISTINCT raw_record['project_id']) AS unique_projects,
    COUNT(DISTINCT raw_record['cluster_id']) AS unique_clusters
FROM greengrid.bronze.project_cluster_mapping;


-- 4. Check for mappings without a matching cluster

SELECT
    m.raw_record['project_id'] AS project_id,
    m.raw_record['cluster_id'] AS cluster_id
FROM greengrid.bronze.project_cluster_mapping AS m
LEFT JOIN greengrid.bronze.weather_locations AS w
    ON m.raw_record['cluster_id']
        = w.raw_record['cluster_id']
WHERE w.raw_record['cluster_id'] IS NULL;


-- 5. Check for mapped projects missing from Silver REPD

SELECT
    m.raw_record['project_id'] AS project_id,
    m.raw_record['site_name'] AS site_name
FROM greengrid.bronze.project_cluster_mapping AS m
LEFT JOIN greengrid.silver.repd_projects AS r
    ON m.raw_record['project_id'] = r.project_id
WHERE r.project_id IS NULL;


-- 6. Validate geographic coordinates

SELECT
    COUNT(*) AS total_locations,
    COUNT_IF(
        TRY_CAST(raw_record['latitude'] AS DOUBLE) IS NULL
        OR NOT (
            TRY_CAST(raw_record['latitude'] AS DOUBLE)
            BETWEEN -90 AND 90
        )
    ) AS invalid_latitudes,
    COUNT_IF(
        TRY_CAST(raw_record['longitude'] AS DOUBLE) IS NULL
        OR NOT (
            TRY_CAST(raw_record['longitude'] AS DOUBLE)
            BETWEEN -180 AND 180
        )
    ) AS invalid_longitudes
FROM greengrid.bronze.weather_locations;