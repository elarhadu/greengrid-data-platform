SELECT
    settlement_date,
    technology,

    COUNT(*) AS expected_periods,

    COUNT_IF(generation_available)
        AS observed_generation_periods,

    COUNT_IF(price_available)
        AS available_price_periods,

    COUNT_IF(weather_available)
        AS available_weather_periods,

    COUNT_IF(valuation_available)
        AS valued_generation_periods,

    SUM(generation_mwh)
        AS observed_generation_mwh,

    SUM(priced_generation_mwh)
        AS priced_generation_mwh,

    SUM(indicative_market_value_gbp)
        AS indicative_market_value_gbp,

    CAST(
        SUM(indicative_market_value_gbp)
        / NULLIF(SUM(priced_generation_mwh), 0)
        AS DECIMAL(18, 6)
    ) AS benchmark_capture_price_gbp_mwh,

    AVG(benchmark_price_gbp_mwh)
        AS average_market_price_gbp_mwh,

    AVG(weighted_temperature_c)
        AS average_temperature_c,

    AVG(weighted_wind_speed_ms)
        AS average_wind_speed_ms,

    AVG(weighted_radiation_wm2)
        AS average_radiation_wm2,

    AVG(weighted_cloud_cover_pct)
        AS average_cloud_cover_pct,

    ROUND(
        COUNT_IF(generation_available)
        * 100.0 / COUNT(*),
        4
    ) AS generation_coverage_pct,

    ROUND(
        COUNT_IF(price_available)
        * 100.0 / COUNT(*),
        4
    ) AS price_coverage_pct,

    ROUND(
        COUNT_IF(weather_available)
        * 100.0 / COUNT(*),
        4
    ) AS weather_coverage_pct,

    ROUND(
        COUNT_IF(valuation_available)
        * 100.0 / COUNT(*),
        4
    ) AS valuation_coverage_pct,

    CURRENT_TIMESTAMP() AS gold_processed_at_utc

FROM greengrid.gold.renewable_performance_half_hourly

GROUP BY
    settlement_date,
    technology