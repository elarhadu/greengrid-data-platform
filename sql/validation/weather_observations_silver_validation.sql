-- 1. Weather coverage by technology

SELECT
    technology,
    COUNT(DISTINCT cluster_id) AS clusters,
    COUNT(*) AS hourly_observations,
    MIN(observation_time) AS earliest_observation,
    MAX(observation_time) AS latest_observation
FROM greengrid.silver.weather_observations
GROUP BY technology
ORDER BY technology;


-- 2. Source version distribution

SELECT
    source_version_count,
    COUNT(*) AS unique_observations,
    SUM(source_version_count) AS original_records
FROM greengrid.silver.weather_observations
GROUP BY source_version_count
ORDER BY source_version_count;


-- 3. Identify incomplete weather clusters

SELECT
    cluster_id,
    COUNT(*) AS observations,
    MIN(observation_time) AS first_observation,
    MAX(observation_time) AS last_observation
FROM greengrid.silver.weather_observations
GROUP BY cluster_id
HAVING COUNT(*) != 17328
    OR MIN(observation_time)
        != TIMESTAMP '2025-01-01 00:00:00'
    OR MAX(observation_time)
        != TIMESTAMP '2026-12-23 23:00:00';


-- 4. Identify duplicate business keys

SELECT
    cluster_id,
    observation_time,
    COUNT(*) AS record_count
FROM greengrid.silver.weather_observations
GROUP BY
    cluster_id,
    observation_time
HAVING COUNT(*) > 1;


-- 5. Measurement summary

SELECT
    technology,

    ROUND(AVG(temperature_c), 2)
        AS average_temperature_c,

    ROUND(AVG(wind_speed_100m_ms), 2)
        AS average_wind_speed_ms,

    ROUND(AVG(shortwave_radiation_wm2), 2)
        AS average_radiation_wm2,

    ROUND(AVG(cloud_cover_pct), 2)
        AS average_cloud_cover_pct

FROM greengrid.silver.weather_observations
GROUP BY technology
ORDER BY technology;