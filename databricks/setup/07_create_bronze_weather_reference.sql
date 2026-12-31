CREATE TABLE IF NOT EXISTS
    greengrid.bronze.weather_locations (
        source_file STRING NOT NULL,
        source_sha256 STRING NOT NULL,
        source_row_number BIGINT NOT NULL,
        bronze_ingested_at_utc TIMESTAMP NOT NULL,
        audit_batch_id STRING NOT NULL,
        audit_run_id STRING NOT NULL,
        raw_record MAP<STRING, STRING> NOT NULL
    )
USING DELTA
COMMENT 'Raw representative weather location records';


CREATE TABLE IF NOT EXISTS
    greengrid.bronze.project_cluster_mapping (
        source_file STRING NOT NULL,
        source_sha256 STRING NOT NULL,
        source_row_number BIGINT NOT NULL,
        bronze_ingested_at_utc TIMESTAMP NOT NULL,
        audit_batch_id STRING NOT NULL,
        audit_run_id STRING NOT NULL,
        raw_record MAP<STRING, STRING> NOT NULL
    )
USING DELTA
COMMENT 'Raw renewable project to weather cluster mapping';


CREATE TABLE IF NOT EXISTS
    greengrid.bronze.weather_candidates (
        source_file STRING NOT NULL,
        source_sha256 STRING NOT NULL,
        source_row_number BIGINT NOT NULL,
        bronze_ingested_at_utc TIMESTAMP NOT NULL,
        audit_batch_id STRING NOT NULL,
        audit_run_id STRING NOT NULL,
        raw_record MAP<STRING, STRING> NOT NULL
    )
USING DELTA
COMMENT 'Raw eligible projects for weather location sampling';