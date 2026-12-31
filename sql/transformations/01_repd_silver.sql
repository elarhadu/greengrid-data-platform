WITH normalized AS (

    SELECT
        source_file,
        source_sha256,
        source_metadata_sha256,
        source_row_number,
        source_publication,
        source_provider,
        source_url,
        source_ingested_at_utc,
        bronze_ingested_at_utc,
        audit_batch_id,
        audit_run_id,

        SHA2(
            TO_JSON(
                ARRAY_SORT(
                    MAP_ENTRIES(raw_record)
                )
            ),
            256
        ) AS source_record_hash,

        TRANSFORM_VALUES(
            raw_record,
            (k, v) -> NULLIF(
                REGEXP_REPLACE(
                    v,
                    r'^\s+|\s+$',
                    ''
                ),
                ''
            )
        ) AS fields

    FROM repd_bronze_snapshot

),

ranked AS (

    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY fields['Ref ID']
            ORDER BY source_row_number
        ) AS duplicate_rank

    FROM normalized

),

typed AS (

    SELECT
        fields['Ref ID'] AS project_id,
        fields['Old Ref ID'] AS old_ref_id,

        fields['Are they re-applying (New REPD Ref)']
            AS reapplication_new_ref_id,

        fields['Are they re-applying (Old REPD Ref) ']
            AS reapplication_old_ref_id,

        fields['Site Name'] AS site_name,

        fields['Operator (or Applicant)']
            AS operator_name,

        fields['Technology Type'] AS technology,

        TRY_CAST(
            fields['Installed Capacity (MWelec)']
            AS DECIMAL(18, 6)
        ) AS capacity_mw,

        fields['Development Status']
            AS development_status,

        fields['Development Status (short)']
            AS development_status_short,

        fields['CHP Enabled'] AS chp_enabled,

        fields['Storage Type'] AS storage_type,

        fields['Storage Co-location REPD Ref ID']
            AS storage_colocation_ref_id,

        fields['Heat Network Ref']
            AS heat_network_ref,

        fields['CfD Allocation Round']
            AS cfd_allocation_round,

        TRY_CAST(
            fields['CfD Capacity (MW)']
            AS DECIMAL(18, 6)
        ) AS cfd_capacity_mw,

        TRY_CAST(
            fields['FiT Tariff (p/kWh)']
            AS DECIMAL(18, 6)
        ) AS fit_tariff_p_per_kwh,

        TRY_CAST(
            fields['RO Banding (ROC/MWh)']
            AS DECIMAL(18, 6)
        ) AS ro_banding_roc_per_mwh,

        fields['Offshore Wind Round']
            AS offshore_wind_round,

        TRY_CAST(
            fields['No. of Turbines']
            AS INT
        ) AS turbine_count,

        TRY_CAST(
            fields['Height of Turbines (m)']
            AS DOUBLE
        ) AS turbine_height_m,

        TRY_CAST(
            fields['Turbine Capacity (MW)']
            AS DECIMAL(18, 6)
        ) AS turbine_capacity_mw,

        TRY_CAST(
            fields['Solar Site Area (sqm)']
            AS DOUBLE
        ) AS solar_site_area_sqm,

        fields['Mounting Type for Solar']
            AS solar_mounting_type,

        fields['Country'] AS country,
        fields['County'] AS county,
        fields['Region'] AS region,
        fields['Address'] AS address,

        UPPER(fields['Post Code']) AS postcode,

        TRY_CAST(
            fields['X-coordinate'] AS DOUBLE
        ) AS easting,

        TRY_CAST(
            fields['Y-coordinate'] AS DOUBLE
        ) AS northing,

        fields['Planning Authority']
            AS planning_authority,

        fields['Planning Application Reference']
            AS planning_application_reference,

        CAST(
            TRY_TO_TIMESTAMP(
                fields['Planning Application Submitted'],
                'dd/MM/yyyy'
            ) AS DATE
        ) AS planning_application_submitted_date,

        CAST(
            TRY_TO_TIMESTAMP(
                fields['Planning Application Withdrawn'],
                'dd/MM/yyyy'
            ) AS DATE
        ) AS planning_application_withdrawn_date,

        CAST(
            TRY_TO_TIMESTAMP(
                fields['Planning Permission  Granted'],
                'dd/MM/yyyy'
            ) AS DATE
        ) AS planning_permission_granted_date,

        CAST(
            TRY_TO_TIMESTAMP(
                fields['Planning Permission Expired'],
                'dd/MM/yyyy'
            ) AS DATE
        ) AS planning_permission_expired_date,

        CAST(
            TRY_TO_TIMESTAMP(
                fields['Planning Permission Refused'],
                'dd/MM/yyyy'
            ) AS DATE
        ) AS planning_permission_refused_date,

        fields['Appeal Reference']
            AS appeal_reference,

        CAST(
            TRY_TO_TIMESTAMP(
                fields['Appeal Lodged'],
                'dd/MM/yyyy'
            ) AS DATE
        ) AS appeal_lodged_date,

        CAST(
            TRY_TO_TIMESTAMP(
                fields['Appeal Granted'],
                'dd/MM/yyyy'
            ) AS DATE
        ) AS appeal_granted_date,

        CAST(
            TRY_TO_TIMESTAMP(
                fields['Appeal Refused'],
                'dd/MM/yyyy'
            ) AS DATE
        ) AS appeal_refused_date,

        CAST(
            TRY_TO_TIMESTAMP(
                fields['Appeal Withdrawn'],
                'dd/MM/yyyy'
            ) AS DATE
        ) AS appeal_withdrawn_date,

        fields['Secretary of State Reference']
            AS secretary_of_state_reference,

        fields['Type of Secretary of State Intervention']
            AS secretary_of_state_intervention_type,

        CAST(
            TRY_TO_TIMESTAMP(
                fields['Secretary of State - Intervened'],
                'dd/MM/yyyy'
            ) AS DATE
        ) AS secretary_of_state_intervened_date,

        CAST(
            TRY_TO_TIMESTAMP(
                fields['Secretary of State - Granted'],
                'dd/MM/yyyy'
            ) AS DATE
        ) AS secretary_of_state_granted_date,

        CAST(
            TRY_TO_TIMESTAMP(
                fields['Secretary of State - Refusal'],
                'dd/MM/yyyy'
            ) AS DATE
        ) AS secretary_of_state_refused_date,

        CAST(
            TRY_TO_TIMESTAMP(
                fields['Judicial Review'],
                'dd/MM/yyyy'
            ) AS DATE
        ) AS judicial_review_date,

        CAST(
            TRY_TO_TIMESTAMP(
                fields['Under Construction'],
                'dd/MM/yyyy'
            ) AS DATE
        ) AS construction_start_date,

        CAST(
            TRY_TO_TIMESTAMP(
                fields['Operational'],
                'dd/MM/yyyy'
            ) AS DATE
        ) AS operational_date,

        CAST(
            TRY_TO_TIMESTAMP(
                fields['Record Last Updated (dd/mm/yyyy)'],
                'dd/MM/yyyy'
            ) AS DATE
        ) AS record_updated_date,

        fields['Share Community Scheme']
            AS share_community_scheme,

        fields AS normalized_fields,

        source_file,
        source_sha256,
        source_metadata_sha256,
        source_row_number,
        source_record_hash,
        source_publication,
        source_provider,
        source_url,
        source_ingested_at_utc,
        bronze_ingested_at_utc,
        audit_batch_id,
        audit_run_id

    FROM ranked

    WHERE duplicate_rank = 1

)

SELECT
    typed.*,

    CASE
        WHEN normalized_fields[
            'Installed Capacity (MWelec)'
        ] IS NULL THEN 'missing'

        WHEN capacity_mw IS NULL
            OR capacity_mw < 0 THEN 'invalid'

        ELSE 'valid'
    END AS capacity_quality_status,

    CASE
        WHEN (
            normalized_fields['X-coordinate'] IS NOT NULL
            AND easting IS NULL
        )
        OR (
            normalized_fields['Y-coordinate'] IS NOT NULL
            AND northing IS NULL
        ) THEN 'invalid'

        WHEN easting IS NULL
            OR northing IS NULL THEN 'missing'

        ELSE 'available'
    END AS coordinate_quality_status,

    CASE
        WHEN normalized_fields['Operational'] IS NULL
            THEN 'missing'

        WHEN operational_date IS NULL
            THEN 'invalid'

        ELSE 'valid'
    END AS operational_date_quality_status,

    FILTER(
        ARRAY(

            CASE
                WHEN normalized_fields[
                    'Installed Capacity (MWelec)'
                ] IS NOT NULL
                AND (
                    capacity_mw IS NULL
                    OR capacity_mw < 0
                )
                THEN 'capacity_mw'
            END,

            CASE
                WHEN normalized_fields['CfD Capacity (MW)']
                    IS NOT NULL
                AND cfd_capacity_mw IS NULL
                THEN 'cfd_capacity_mw'
            END,

            CASE
                WHEN normalized_fields['FiT Tariff (p/kWh)']
                    IS NOT NULL
                AND fit_tariff_p_per_kwh IS NULL
                THEN 'fit_tariff_p_per_kwh'
            END,

            CASE
                WHEN normalized_fields['RO Banding (ROC/MWh)']
                    IS NOT NULL
                AND ro_banding_roc_per_mwh IS NULL
                THEN 'ro_banding_roc_per_mwh'
            END,

            CASE
                WHEN normalized_fields['No. of Turbines']
                    IS NOT NULL
                AND turbine_count IS NULL
                THEN 'turbine_count'
            END,

            CASE
                WHEN normalized_fields['Height of Turbines (m)']
                    IS NOT NULL
                AND turbine_height_m IS NULL
                THEN 'turbine_height_m'
            END,

            CASE
                WHEN normalized_fields['Turbine Capacity (MW)']
                    IS NOT NULL
                AND turbine_capacity_mw IS NULL
                THEN 'turbine_capacity_mw'
            END,

            CASE
                WHEN normalized_fields['Solar Site Area (sqm)']
                    IS NOT NULL
                AND solar_site_area_sqm IS NULL
                THEN 'solar_site_area_sqm'
            END,

            CASE
                WHEN normalized_fields['X-coordinate']
                    IS NOT NULL
                AND easting IS NULL
                THEN 'easting'
            END,

            CASE
                WHEN normalized_fields['Y-coordinate']
                    IS NOT NULL
                AND northing IS NULL
                THEN 'northing'
            END,

            CASE
                WHEN normalized_fields[
                    'Planning Application Submitted'
                ] IS NOT NULL
                AND planning_application_submitted_date IS NULL
                THEN 'planning_application_submitted_date'
            END,

            CASE
                WHEN normalized_fields[
                    'Planning Application Withdrawn'
                ] IS NOT NULL
                AND planning_application_withdrawn_date IS NULL
                THEN 'planning_application_withdrawn_date'
            END,

            CASE
                WHEN normalized_fields[
                    'Planning Permission  Granted'
                ] IS NOT NULL
                AND planning_permission_granted_date IS NULL
                THEN 'planning_permission_granted_date'
            END,

            CASE
                WHEN normalized_fields[
                    'Planning Permission Expired'
                ] IS NOT NULL
                AND planning_permission_expired_date IS NULL
                THEN 'planning_permission_expired_date'
            END,

            CASE
                WHEN normalized_fields[
                    'Planning Permission Refused'
                ] IS NOT NULL
                AND planning_permission_refused_date IS NULL
                THEN 'planning_permission_refused_date'
            END,

            CASE
                WHEN normalized_fields['Appeal Lodged']
                    IS NOT NULL
                AND appeal_lodged_date IS NULL
                THEN 'appeal_lodged_date'
            END,

            CASE
                WHEN normalized_fields['Appeal Granted']
                    IS NOT NULL
                AND appeal_granted_date IS NULL
                THEN 'appeal_granted_date'
            END,

            CASE
                WHEN normalized_fields['Appeal Refused']
                    IS NOT NULL
                AND appeal_refused_date IS NULL
                THEN 'appeal_refused_date'
            END,

            CASE
                WHEN normalized_fields['Appeal Withdrawn']
                    IS NOT NULL
                AND appeal_withdrawn_date IS NULL
                THEN 'appeal_withdrawn_date'
            END,

            CASE
                WHEN normalized_fields[
                    'Secretary of State - Intervened'
                ] IS NOT NULL
                AND secretary_of_state_intervened_date IS NULL
                THEN 'secretary_of_state_intervened_date'
            END,

            CASE
                WHEN normalized_fields[
                    'Secretary of State - Granted'
                ] IS NOT NULL
                AND secretary_of_state_granted_date IS NULL
                THEN 'secretary_of_state_granted_date'
            END,

            CASE
                WHEN normalized_fields[
                    'Secretary of State - Refusal'
                ] IS NOT NULL
                AND secretary_of_state_refused_date IS NULL
                THEN 'secretary_of_state_refused_date'
            END,

            CASE
                WHEN normalized_fields['Judicial Review']
                    IS NOT NULL
                AND judicial_review_date IS NULL
                THEN 'judicial_review_date'
            END,

            CASE
                WHEN normalized_fields['Under Construction']
                    IS NOT NULL
                AND construction_start_date IS NULL
                THEN 'construction_start_date'
            END,

            CASE
                WHEN normalized_fields['Operational']
                    IS NOT NULL
                AND operational_date IS NULL
                THEN 'operational_date'
            END,

            CASE
                WHEN normalized_fields[
                    'Record Last Updated (dd/mm/yyyy)'
                ] IS NOT NULL
                AND record_updated_date IS NULL
                THEN 'record_updated_date'
            END

        ),
        field -> field IS NOT NULL
    ) AS invalid_source_fields,

    CURRENT_TIMESTAMP() AS silver_transformed_at_utc

FROM typed;