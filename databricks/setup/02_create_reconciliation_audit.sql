-- GreenGrid reconciliation monitoring tables.

CREATE SCHEMA IF NOT EXISTS greengrid.monitoring;

CREATE TABLE IF NOT EXISTS
    greengrid.monitoring.reconciliation_runs (
        batch_id STRING NOT NULL,
        run_id STRING NOT NULL,
        manifest_filename STRING NOT NULL,
        source STRING NOT NULL,
        volume_path STRING NOT NULL,
        started_at_utc TIMESTAMP NOT NULL,
        completed_at_utc TIMESTAMP NOT NULL,
        expected_files BIGINT,
        actual_files BIGINT,
        verified_files BIGINT,
        failed_files BIGINT,
        expected_bytes BIGINT,
        actual_bytes BIGINT,
        verification_pct DOUBLE,
        status STRING NOT NULL,
        error_message STRING
    )
USING DELTA
COMMENT 'Audit history of GreenGrid manifest reconciliation attempts';


CREATE TABLE IF NOT EXISTS
    greengrid.monitoring.reconciliation_files (
        batch_id STRING NOT NULL,
        run_id STRING NOT NULL,
        manifest_filename STRING NOT NULL,
        source STRING NOT NULL,
        relative_path STRING NOT NULL,
        expected_size_bytes BIGINT,
        actual_size_bytes BIGINT,
        expected_sha256 STRING,
        actual_sha256 STRING,
        transfer_status STRING,
        verification_status STRING NOT NULL,
        verified_at_utc TIMESTAMP NOT NULL
    )
USING DELTA
COMMENT 'File-level size and SHA-256 reconciliation audit results';