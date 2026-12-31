-- 1. Source inventory

SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT source_file) AS source_batches,
    COUNT(DISTINCT raw_record['documentId']) AS unique_documents,
    COUNT(DISTINCT raw_record['psrType']) AS technologies
FROM greengrid.bronze.elexon_generation;


-- 2. Generation coverage by technology

SELECT
    raw_record['psrType'] AS technology,
    COUNT(*) AS raw_records,
    COUNT(DISTINCT raw_record['startTime'])
        AS unique_generation_timestamps,
    MIN(raw_record['startTime']) AS earliest_generation,
    MAX(raw_record['startTime']) AS latest_generation,
    ROUND(
        MIN(TRY_CAST(raw_record['quantity'] AS DOUBLE)),
        3
    ) AS minimum_mw,
    ROUND(
        MAX(TRY_CAST(raw_record['quantity'] AS DOUBLE)),
        3
    ) AS maximum_mw
FROM greengrid.bronze.elexon_generation
GROUP BY raw_record['psrType']
ORDER BY technology;


-- 3. Document revision distribution

SELECT
    TRY_CAST(
        raw_record['documentRevisionNumber'] AS INT
    ) AS revision,
    COUNT(*) AS total_records,
    COUNT(DISTINCT raw_record['documentId'])
        AS unique_documents
FROM greengrid.bronze.elexon_generation
GROUP BY revision
ORDER BY revision;


-- 4. Validate numeric and temporal fields

SELECT
    COUNT(*) AS total_records,

    COUNT_IF(
        TRY_CAST(raw_record['quantity'] AS DOUBLE) IS NULL
    ) AS invalid_quantity,

    COUNT_IF(
        TRY_CAST(raw_record['quantity'] AS DOUBLE) < 0
    ) AS negative_quantity,

    COUNT_IF(
        TRY_CAST(raw_record['quantity'] AS DOUBLE) = 0
    ) AS zero_quantity,

    COUNT_IF(
        TRY_CAST(raw_record['startTime'] AS TIMESTAMP)
            IS NULL
    ) AS invalid_generation_timestamp,

    COUNT_IF(
        TRY_CAST(raw_record['publishTime'] AS TIMESTAMP)
            IS NULL
    ) AS invalid_publication_timestamp,

    COUNT_IF(
        TRY_CAST(raw_record['settlementDate'] AS DATE)
            IS NULL
    ) AS invalid_settlement_date,

    COUNT_IF(
        TRY_CAST(raw_record['settlementPeriod'] AS INT)
            IS NULL
        OR NOT (
            TRY_CAST(raw_record['settlementPeriod'] AS INT)
            BETWEEN 1 AND 50
        )
    ) AS invalid_settlement_period,

    COUNT_IF(
        TRY_CAST(raw_record['publishTime'] AS TIMESTAMP)
        < TRY_CAST(raw_record['startTime'] AS TIMESTAMP)
    ) AS negative_publication_delay

FROM greengrid.bronze.elexon_generation;


-- 5. Duplicate business key analysis

WITH generation_keys AS (
    SELECT
        raw_record['startTime'] AS generation_time,
        raw_record['psrType'] AS technology,
        COUNT(*) AS record_count,
        COUNT(DISTINCT raw_record['documentId'])
            AS distinct_documents,
        COUNT(DISTINCT raw_record['quantity'])
            AS distinct_quantities
    FROM greengrid.bronze.elexon_generation
    GROUP BY
        raw_record['startTime'],
        raw_record['psrType']
)

SELECT
    COUNT(*) AS unique_business_keys,

    COUNT_IF(record_count > 1) AS overlapping_keys,

    SUM(record_count - 1) AS excess_records,

    COUNT_IF(distinct_documents > 1)
        AS keys_with_multiple_documents,

    COUNT_IF(distinct_quantities > 1)
        AS keys_with_different_quantities

FROM generation_keys;


-- 6. Inspect overlapping generation observations

SELECT
    raw_record['startTime'] AS generation_time,
    raw_record['psrType'] AS technology,
    COUNT(*) AS record_count,

    COUNT(DISTINCT raw_record['documentId'])
        AS distinct_documents,

    COUNT(DISTINCT raw_record['documentRevisionNumber'])
        AS distinct_revisions,

    COUNT(DISTINCT raw_record['quantity'])
        AS distinct_quantities,

    COUNT(DISTINCT source_file)
        AS distinct_source_files

FROM greengrid.bronze.elexon_generation

GROUP BY
    raw_record['startTime'],
    raw_record['psrType']

HAVING COUNT(*) > 1

ORDER BY
    distinct_quantities DESC,
    distinct_revisions DESC,
    record_count DESC,
    generation_time

LIMIT 20;

SELECT
    raw_record['documentId'] AS document_id,
    raw_record['documentRevisionNumber'] AS revision,
    raw_record['startTime'] AS generation_time,
    raw_record['publishTime'] AS publication_time,
    raw_record['psrType'] AS technology,
    raw_record['quantity'] AS generation_mw,
    source_file
FROM greengrid.bronze.elexon_generation
WHERE raw_record['startTime'] = '2026-03-17T09:30:00Z'
    AND raw_record['psrType'] = 'Solar'
ORDER BY
    TRY_CAST(raw_record['publishTime'] AS TIMESTAMP) DESC,
    TRY_CAST(raw_record['documentRevisionNumber'] AS INT) DESC;

WITH document_scope AS (
    SELECT
        raw_record['documentId'] AS document_id,
        raw_record['psrType'] AS technology,
        COUNT(DISTINCT raw_record['startTime'])
            AS generation_timestamps
    FROM greengrid.bronze.elexon_generation
    GROUP BY
        raw_record['documentId'],
        raw_record['psrType']
)

SELECT
    COUNT(*) AS document_technology_keys,
    COUNT_IF(generation_timestamps > 1)
        AS documents_spanning_multiple_periods
FROM document_scope;

WITH typed_records AS (
    SELECT
        raw_record['documentId'] AS document_id,

        TRY_CAST(
            raw_record['documentRevisionNumber'] AS INT
        ) AS revision,

        raw_record['psrType'] AS technology,

        TRY_CAST(
            raw_record['startTime'] AS TIMESTAMP
        ) AS generation_time,

        TRY_CAST(
            raw_record['publishTime'] AS TIMESTAMP
        ) AS publication_time,

        TRY_CAST(
            raw_record['quantity'] AS DECIMAL(18, 6)
        ) AS generation_mw,

        raw_record['settlementDate'] AS settlement_date,
        raw_record['settlementPeriod'] AS settlement_period,
        raw_record['businessType'] AS business_type

    FROM greengrid.bronze.elexon_generation
),

document_versions AS (
    SELECT
        *,
        DENSE_RANK() OVER (
            PARTITION BY
                generation_time,
                technology,
                document_id
            ORDER BY
                revision DESC,
                publication_time DESC
        ) AS document_rank
    FROM typed_records
),

latest_documents AS (
    SELECT
        *,
        DENSE_RANK() OVER (
            PARTITION BY
                generation_time,
                technology
            ORDER BY publication_time DESC
        ) AS publication_rank
    FROM document_versions
    WHERE document_rank = 1
),

latest_keys AS (
    SELECT
        generation_time,
        technology,

        COUNT(*) AS candidate_records,

        COUNT(
            DISTINCT STRUCT(
                generation_mw,
                settlement_date,
                settlement_period,
                business_type
            )
        ) AS distinct_values

    FROM latest_documents

    WHERE publication_rank = 1

    GROUP BY
        generation_time,
        technology
)

SELECT
    COUNT(*) AS resolved_business_keys,

    COUNT_IF(candidate_records > 1)
        AS keys_with_tied_latest_records,

    COUNT_IF(distinct_values > 1)
        AS ambiguous_latest_keys

FROM latest_keys;

WITH generation_coverage AS (
    SELECT
        raw_record['psrType'] AS technology,

        MIN(
            TRY_CAST(raw_record['startTime'] AS TIMESTAMP)
        ) AS first_timestamp,

        MAX(
            TRY_CAST(raw_record['startTime'] AS TIMESTAMP)
        ) AS last_timestamp,

        COUNT(
            DISTINCT TRY_CAST(
                raw_record['startTime'] AS TIMESTAMP
            )
        ) AS observed_periods

    FROM greengrid.bronze.elexon_generation
    GROUP BY raw_record['psrType']
),

expected_coverage AS (
    SELECT
        *,
        CAST(
            TIMESTAMPDIFF(
                MINUTE,
                first_timestamp,
                last_timestamp
            ) / 30 AS BIGINT
        ) + 1 AS expected_periods
    FROM generation_coverage
)

SELECT
    technology,
    first_timestamp,
    last_timestamp,
    expected_periods,
    observed_periods,
    expected_periods - observed_periods AS missing_periods,

    ROUND(
        observed_periods * 100.0 / expected_periods,
        4
    ) AS coverage_pct

FROM expected_coverage
ORDER BY technology;