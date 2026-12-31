CREATE TABLE IF NOT EXISTS
    greengrid.bronze.market_prices (
        source_file STRING NOT NULL,
        source_sha256 STRING NOT NULL,
        source_metadata_sha256 STRING NOT NULL,
        source_row_number BIGINT NOT NULL,
        source_dataset STRING NOT NULL,
        source_provider STRING,
        source_url STRING,
        source_settlement_start_date DATE,
        source_settlement_end_date DATE,
        source_batch_from_utc TIMESTAMP,
        source_batch_to_utc TIMESTAMP,
        source_ingested_at_utc TIMESTAMP,
        bronze_ingested_at_utc TIMESTAMP NOT NULL,
        audit_batch_id STRING NOT NULL,
        audit_run_id STRING NOT NULL,
        raw_record MAP<STRING, STRING> NOT NULL
    )
USING DELTA
COMMENT 'Raw Elexon Market Index Data with settlement and ingestion lineage';