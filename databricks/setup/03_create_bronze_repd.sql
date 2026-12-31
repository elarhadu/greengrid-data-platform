CREATE TABLE IF NOT EXISTS
    greengrid.bronze.repd_projects (
        source_file STRING NOT NULL,
        source_sha256 STRING NOT NULL,
        source_metadata_sha256 STRING NOT NULL,
        source_row_number BIGINT NOT NULL,
        source_publication STRING,
        source_provider STRING,
        source_url STRING,
        source_ingested_at_utc TIMESTAMP,
        bronze_ingested_at_utc TIMESTAMP NOT NULL,
        audit_batch_id STRING NOT NULL,
        audit_run_id STRING NOT NULL,
        raw_record MAP<STRING, STRING> NOT NULL
    )
USING DELTA
COMMENT 'Raw REPD project records with source and ingestion lineage';