SELECT
    NULLIF(TRIM(raw_record['dataset']), '')
        AS dataset,

    NULLIF(TRIM(raw_record['documentId']), '')
        AS document_id,

    TRY_CAST(
        raw_record['documentRevisionNumber'] AS INT
    ) AS revision,

    NULLIF(TRIM(raw_record['businessType']), '')
        AS business_type,

    NULLIF(TRIM(raw_record['psrType']), '')
        AS technology,

    CASE TRIM(raw_record['psrType'])
        WHEN 'Solar' THEN 'Solar Photovoltaics'
        WHEN 'Wind Onshore' THEN 'Wind Onshore'
        WHEN 'Wind Offshore' THEN 'Wind Offshore'
        ELSE NULL
    END AS technology_standardised,

    TRY_CAST(
        raw_record['startTime'] AS TIMESTAMP
    ) AS generation_time,

    TRY_CAST(
        raw_record['publishTime'] AS TIMESTAMP
    ) AS publication_time,

    TRY_CAST(
        raw_record['settlementDate'] AS DATE
    ) AS settlement_date,

    TRY_CAST(
        raw_record['settlementPeriod'] AS INT
    ) AS settlement_period,

    TRY_CAST(
        raw_record['quantity'] AS DECIMAL(18, 6)
    ) AS generation_mw,

    source_file,
    source_sha256,
    source_row_number,
    bronze_ingested_at_utc,
    audit_batch_id,
    audit_run_id

FROM greengrid.bronze.elexon_generation