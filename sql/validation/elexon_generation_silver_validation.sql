-- 1. Silver generation inventory

SELECT
    technology,
    COUNT(*) AS total_records,
    COUNT(DISTINCT generation_time) AS unique_periods,
    MIN(generation_time) AS earliest_generation,
    MAX(generation_time) AS latest_generation
FROM greengrid.silver.elexon_generation
GROUP BY technology
ORDER BY technology;


-- 2. Verify resolution of the four solar publications

SELECT
    document_id,
    revision,
    technology,
    generation_time,
    publication_time,
    generation_mw,
    generation_mwh
FROM greengrid.silver.elexon_generation
WHERE generation_time = TIMESTAMP '2026-03-17 09:30:00'
    AND technology = 'Solar';


-- 3. Identify missing settlement dates

SELECT
    settlement_date,
    technology,
    COUNT(*) AS missing_periods
FROM greengrid.monitoring.elexon_generation_gaps
GROUP BY
    settlement_date,
    technology
ORDER BY
    settlement_date,
    technology;


-- 4. Independent coverage reconciliation

WITH observed AS (
    SELECT
        technology,
        COUNT(*) AS observed_periods
    FROM greengrid.silver.elexon_generation
    GROUP BY technology
),

missing AS (
    SELECT
        technology,
        COUNT(*) AS missing_periods
    FROM greengrid.monitoring.elexon_generation_gaps
    GROUP BY technology
)

SELECT
    o.technology,

    o.observed_periods,

    m.missing_periods,

    o.observed_periods + m.missing_periods
        AS expected_periods,

    ROUND(
        o.observed_periods * 100.0
        / (o.observed_periods + m.missing_periods),
        4
    ) AS coverage_pct

FROM observed AS o
INNER JOIN missing AS m
    ON o.technology = m.technology

ORDER BY o.technology;


-- 5. Check for duplicate Silver business keys

SELECT
    generation_time,
    technology,
    COUNT(*) AS record_count
FROM greengrid.silver.elexon_generation
GROUP BY
    generation_time,
    technology
HAVING COUNT(*) > 1;