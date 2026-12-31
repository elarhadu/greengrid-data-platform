SELECT
    NULLIF(TRIM(raw_record['dataset']), '')
        AS dataset,

    NULLIF(TRIM(raw_record['dataProvider']), '')
        AS data_provider,

    TRY_CAST(
        raw_record['startTime'] AS TIMESTAMP
    ) AS settlement_time,

    TRY_CAST(
        raw_record['settlementDate'] AS DATE
    ) AS settlement_date,

    TRY_CAST(
        raw_record['settlementPeriod'] AS INT
    ) AS settlement_period,

    TRY_CAST(
        raw_record['price'] AS DECIMAL(18, 6)
    ) AS price_gbp_mwh,

    TRY_CAST(
        raw_record['volume'] AS DECIMAL(18, 6)
    ) AS volume_mwh,

    source_file,
    source_sha256,
    source_row_number,
    bronze_ingested_at_utc,
    audit_batch_id,
    audit_run_id,

    CURRENT_TIMESTAMP()
        AS silver_processed_at_utc

FROM greengrid.bronze.market_prices