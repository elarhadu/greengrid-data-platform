-- 1. Provider-level inventory

SELECT
    data_provider,
    COUNT(*) AS total_records,
    COUNT_IF(volume_mwh > 0) AS active_records,
    COUNT_IF(price_gbp_mwh < 0) AS negative_prices,
    COUNT_IF(volume_mwh = 0) AS zero_volume_records
FROM greengrid.silver.market_prices
GROUP BY data_provider
ORDER BY data_provider;


-- 2. Combined benchmark coverage

SELECT
    price_quality_status,
    COUNT(*) AS settlement_periods,
    ROUND(
        AVG(benchmark_price_gbp_mwh),
        2
    ) AS average_price_gbp_mwh
FROM greengrid.silver.market_price_index
GROUP BY price_quality_status;


-- 3. Verify daylight saving settlement days

SELECT
    settlement_date,
    COUNT(*) AS settlement_periods
FROM greengrid.silver.market_price_index
GROUP BY settlement_date
HAVING COUNT(*) != 48
ORDER BY settlement_date;


-- 4. Unavailable price periods

SELECT
    settlement_time,
    settlement_date,
    settlement_period,
    observed_provider_count,
    active_provider_count,
    benchmark_price_gbp_mwh,
    provider_coverage_status
FROM greengrid.silver.market_price_index
WHERE price_quality_status = 'unavailable'
ORDER BY settlement_time;


-- 5. Independent weighted price reconciliation

WITH provider_benchmark AS (
    SELECT
        settlement_time,
        SUM(price_gbp_mwh * volume_mwh)
            / SUM(volume_mwh)
            AS expected_benchmark
    FROM greengrid.silver.market_prices
    WHERE volume_mwh > 0
    GROUP BY settlement_time
)

SELECT
    i.settlement_time,
    i.benchmark_price_gbp_mwh,
    p.expected_benchmark
FROM greengrid.silver.market_price_index AS i
INNER JOIN provider_benchmark AS p
    ON i.settlement_time = p.settlement_time
WHERE i.benchmark_price_gbp_mwh IS NULL
    OR ABS(
        i.benchmark_price_gbp_mwh
        - p.expected_benchmark
    ) > 0.000001;