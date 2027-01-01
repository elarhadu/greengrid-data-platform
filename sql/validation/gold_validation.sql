-- 1. Gold table inventory

SELECT
    'renewable_performance_half_hourly' AS table_name,
    COUNT(*) AS records
FROM greengrid.gold.renewable_performance_half_hourly

UNION ALL

SELECT
    'renewable_performance_daily',
    COUNT(*)
FROM greengrid.gold.renewable_performance_daily

UNION ALL

SELECT
    'project_capacity_summary',
    COUNT(*)
FROM greengrid.gold.project_capacity_summary;


-- 2. Performance coverage by technology

SELECT
    technology,

    COUNT(*) AS expected_periods,

    COUNT_IF(generation_available)
        AS generation_periods,

    COUNT_IF(price_available)
        AS price_periods,

    COUNT_IF(weather_available)
        AS weather_periods,

    ROUND(
        COUNT_IF(generation_available)
        * 100.0 / COUNT(*),
        4
    ) AS generation_coverage_pct

FROM greengrid.gold.renewable_performance_half_hourly

GROUP BY technology
ORDER BY technology;


-- 3. Historical generation and benchmark value

SELECT
    technology,

    ROUND(
        SUM(observed_generation_mwh) / 1000,
        2
    ) AS observed_generation_gwh,

    ROUND(
        SUM(priced_generation_mwh) / 1000,
        2
    ) AS priced_generation_gwh,

    ROUND(
        SUM(indicative_market_value_gbp),
        2
    ) AS indicative_market_value_gbp,

    ROUND(
        SUM(indicative_market_value_gbp)
        / NULLIF(SUM(priced_generation_mwh), 0),
        2
    ) AS benchmark_capture_price_gbp_mwh

FROM greengrid.gold.renewable_performance_daily

GROUP BY technology
ORDER BY technology;


-- 4. Known operational project capacity

SELECT
    technology,
    SUM(project_count) AS operational_projects,
    ROUND(
        SUM(known_capacity_mw),
        2
    ) AS known_operational_capacity_mw

FROM greengrid.gold.project_capacity_summary

WHERE development_status = 'Operational'

GROUP BY technology
ORDER BY known_operational_capacity_mw DESC;


-- 5. Duplicate half-hourly business keys

SELECT
    settlement_time,
    technology,
    COUNT(*) AS record_count

FROM greengrid.gold.renewable_performance_half_hourly

GROUP BY
    settlement_time,
    technology

HAVING COUNT(*) > 1;