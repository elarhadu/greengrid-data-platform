SELECT
    NULLIF(TRIM(raw_record['project_id']), '')
        AS project_id,

    NULLIF(TRIM(raw_record['site_name']), '')
        AS site_name,

    NULLIF(TRIM(raw_record['technology']), '')
        AS technology,

    TRY_CAST(
        raw_record['capacity_mw'] AS DECIMAL(18, 6)
    ) AS capacity_mw,

    NULLIF(TRIM(raw_record['country']), '')
        AS country,

    NULLIF(TRIM(raw_record['region']), '')
        AS region,

    TRY_CAST(raw_record['operational_date'] AS DATE)
        AS operational_date,

    TRY_CAST(raw_record['easting'] AS DOUBLE)
        AS easting,

    TRY_CAST(raw_record['northing'] AS DOUBLE)
        AS northing,

    TRY_CAST(raw_record['latitude'] AS DOUBLE)
        AS latitude,

    TRY_CAST(raw_record['longitude'] AS DOUBLE)
        AS longitude,

    NULLIF(TRIM(raw_record['cluster_id']), '')
        AS cluster_id,

    NULLIF(
        TRIM(raw_record['representative_project_id']), ''
    ) AS representative_project_id,

    TRY_CAST(
        raw_record['distance_to_representative_km'] AS DOUBLE
    ) AS distance_to_representative_km,

    source_file,
    source_sha256,
    source_row_number,
    bronze_ingested_at_utc,
    audit_batch_id,
    audit_run_id,

    CURRENT_TIMESTAMP() AS silver_processed_at_utc

FROM greengrid.bronze.project_cluster_mapping