CREATE TABLE IF NOT EXISTS
    greengrid.bronze.weather_observations (
        source_file STRING NOT NULL,
        source_sha256 STRING NOT NULL,
        source_metadata_sha256 STRING NOT NULL,
        source_row_number BIGINT NOT NULL,
        cluster_id STRING NOT NULL,
        technology STRING NOT NULL,
        representative_project_id STRING,
        representative_site_name STRING,
        source_provider STRING,
        source_url STRING,
        source_model STRING,
        requested_latitude DOUBLE,
        requested_longitude DOUBLE,
        returned_latitude DOUBLE,
        returned_longitude DOUBLE,
        grid_displacement_km DOUBLE,
        cluster_capacity_mw DOUBLE,
        technology_capacity_weight DOUBLE,
        source_start_date DATE,
        source_end_date DATE,
        source_ingested_at_utc TIMESTAMP,
        bronze_ingested_at_utc TIMESTAMP NOT NULL,
        audit_batch_id STRING NOT NULL,
        audit_run_id STRING NOT NULL,
        hourly_units MAP<STRING, STRING>,
        raw_record MAP<STRING, STRING> NOT NULL
    )
USING DELTA
COMMENT 'Raw hourly Open-Meteo weather observations with cluster and source lineage';