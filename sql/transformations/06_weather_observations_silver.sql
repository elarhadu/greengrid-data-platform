SELECT
    NULLIF(TRIM(cluster_id), '') AS cluster_id,

    NULLIF(TRIM(technology), '') AS technology,

    TRY_CAST(
        raw_record['time'] AS TIMESTAMP
    ) AS observation_time,

    TRY_CAST(
        raw_record['temperature_2m'] AS DOUBLE
    ) AS temperature_c,

    TRY_CAST(
        raw_record['precipitation'] AS DOUBLE
    ) AS precipitation_mm,

    TRY_CAST(
        raw_record['cloud_cover'] AS DOUBLE
    ) AS cloud_cover_pct,

    TRY_CAST(
        raw_record['wind_speed_10m'] AS DOUBLE
    ) AS wind_speed_10m_ms,

    TRY_CAST(
        raw_record['wind_speed_100m'] AS DOUBLE
    ) AS wind_speed_100m_ms,

    TRY_CAST(
        raw_record['wind_direction_100m'] AS DOUBLE
    ) AS wind_direction_100m_deg,

    TRY_CAST(
        raw_record['shortwave_radiation'] AS DOUBLE
    ) AS shortwave_radiation_wm2,

    TRY_CAST(
        raw_record['direct_radiation'] AS DOUBLE
    ) AS direct_radiation_wm2,

    TRY_CAST(
        raw_record['diffuse_radiation'] AS DOUBLE
    ) AS diffuse_radiation_wm2,

    source_file,
    source_sha256,
    source_row_number,

    TRY_CAST(
        source_ingested_at_utc AS TIMESTAMP
    ) AS source_ingested_at_utc,

    bronze_ingested_at_utc,
    audit_batch_id,
    audit_run_id

FROM greengrid.bronze.weather_observations