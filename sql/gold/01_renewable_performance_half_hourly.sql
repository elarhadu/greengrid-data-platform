WITH expected_clusters AS (

    SELECT
        technology,
        COUNT(*) AS expected_cluster_count
    FROM greengrid.silver.weather_locations
    GROUP BY technology

),

weighted_weather AS (

    SELECT
        w.observation_time,
        w.technology,

        COUNT(*) AS observed_cluster_count,

        SUM(l.technology_capacity_weight)
            AS observed_capacity_weight,

        SUM(
            w.temperature_c
            * l.technology_capacity_weight
        ) / NULLIF(
            SUM(l.technology_capacity_weight), 0
        ) AS weighted_temperature_c,

        SUM(
            w.wind_speed_100m_ms
            * l.technology_capacity_weight
        ) / NULLIF(
            SUM(l.technology_capacity_weight), 0
        ) AS weighted_wind_speed_ms,

        SUM(
            w.shortwave_radiation_wm2
            * l.technology_capacity_weight
        ) / NULLIF(
            SUM(l.technology_capacity_weight), 0
        ) AS weighted_radiation_wm2,

        SUM(
            w.cloud_cover_pct
            * l.technology_capacity_weight
        ) / NULLIF(
            SUM(l.technology_capacity_weight), 0
        ) AS weighted_cloud_cover_pct

    FROM greengrid.silver.weather_observations AS w

    INNER JOIN greengrid.silver.weather_locations AS l
        ON w.cluster_id = l.cluster_id
        AND w.technology = l.technology

    GROUP BY
        w.observation_time,
        w.technology

),

joined AS (

    SELECT
        p.settlement_time,
        p.settlement_date,
        p.settlement_period,

        t.technology,

        g.generation_mw,
        g.generation_mwh,

        p.benchmark_price_gbp_mwh,
        p.price_quality_status,
        p.provider_coverage_status,

        w.weighted_temperature_c,
        w.weighted_wind_speed_ms,
        w.weighted_radiation_wm2,
        w.weighted_cloud_cover_pct,

        t.expected_cluster_count,

        COALESCE(
            w.observed_cluster_count, 0
        ) AS observed_cluster_count,

        g.generation_mwh IS NOT NULL
            AS generation_available,

        p.benchmark_price_gbp_mwh IS NOT NULL
            AS price_available,

        COALESCE(
            w.observed_cluster_count
                = t.expected_cluster_count
            AND ABS(
                w.observed_capacity_weight - 1.0
            ) <= 0.00000001,
            FALSE
        ) AS weather_available

    FROM greengrid.silver.market_price_index AS p

    CROSS JOIN expected_clusters AS t

    LEFT JOIN greengrid.silver.elexon_generation AS g
        ON p.settlement_time = g.generation_time
        AND t.technology = g.technology_standardised

    LEFT JOIN weighted_weather AS w
        ON DATE_TRUNC(
            'HOUR', p.settlement_time
        ) = w.observation_time
        AND t.technology = w.technology

)

SELECT
    settlement_time,
    settlement_date,
    settlement_period,
    technology,

    generation_mw,
    generation_mwh,

    benchmark_price_gbp_mwh,

    CASE
        WHEN generation_available AND price_available
        THEN generation_mwh
    END AS priced_generation_mwh,

    CASE
        WHEN generation_available AND price_available
        THEN CAST(
            generation_mwh
            * benchmark_price_gbp_mwh
            AS DECIMAL(28, 8)
        )
    END AS indicative_market_value_gbp,

    CASE
        WHEN weather_available
        THEN weighted_temperature_c
    END AS weighted_temperature_c,

    CASE
        WHEN weather_available
        THEN weighted_wind_speed_ms
    END AS weighted_wind_speed_ms,

    CASE
        WHEN weather_available
        THEN weighted_radiation_wm2
    END AS weighted_radiation_wm2,

    CASE
        WHEN weather_available
        THEN weighted_cloud_cover_pct
    END AS weighted_cloud_cover_pct,

    generation_available,
    price_available,
    weather_available,

    generation_available AND price_available
        AS valuation_available,

    expected_cluster_count,
    observed_cluster_count,

    price_quality_status,
    provider_coverage_status,

    CURRENT_TIMESTAMP() AS gold_processed_at_utc

FROM joined