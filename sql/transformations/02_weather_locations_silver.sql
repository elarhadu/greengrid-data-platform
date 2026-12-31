SELECT
    NULLIF(TRIM(raw_record['cluster_id']), '') AS cluster_id,
    NULLIF(TRIM(raw_record['technology']), '') AS technology,

    NULLIF(
        TRIM(raw_record['representative_project_id']), ''
    ) AS representative_project_id,

    NULLIF(
        TRIM(raw_record['representative_site_name']), ''
    ) AS representative_site_name,

    NULLIF(TRIM(raw_record['country']), '') AS country,
    NULLIF(TRIM(raw_record['region']), '') AS region,

    TRY_CAST(raw_record['latitude'] AS DOUBLE)
        AS latitude,

    TRY_CAST(raw_record['longitude'] AS DOUBLE)
        AS longitude,

    TRY_CAST(raw_record['centre_easting'] AS DOUBLE)
        AS centre_easting,

    TRY_CAST(raw_record['centre_northing'] AS DOUBLE)
        AS centre_northing,

    TRY_CAST(raw_record['project_count'] AS BIGINT)
        AS project_count,

    TRY_CAST(
        raw_record['cluster_capacity_mw'] AS DECIMAL(18, 6)
    ) AS cluster_capacity_mw,

    TRY_CAST(
        raw_record['technology_capacity_weight'] AS DOUBLE
    ) AS technology_capacity_weight,

    TRY_CAST(raw_record['mean_distance_km'] AS DOUBLE)
        AS mean_distance_km,

    TRY_CAST(
        raw_record['weighted_mean_distance_km'] AS DOUBLE
    ) AS weighted_mean_distance_km,

    TRY_CAST(raw_record['max_distance_km'] AS DOUBLE)
        AS max_distance_km,

    source_file,
    source_sha256,
    source_row_number,
    bronze_ingested_at_utc,
    audit_batch_id,
    audit_run_id,

    CURRENT_TIMESTAMP() AS silver_processed_at_utc

FROM greengrid.bronze.weather_locations