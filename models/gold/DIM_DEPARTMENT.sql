-- [DESIGN RATIONALE] Department is modeled as a reusable SCD2 dimension at one row per department business key DEPARTMENT_ID and version. Relationship-specific manager information is intentionally excluded because it is stored on the employee-department link satellite.
WITH source_snapshot AS (
    WITH
    base_src AS (
        SELECT * FROM {{ ref('HUB_DEPARTMENT') }}
    ),
    src_1 AS (
        SELECT * FROM {{ ref('SAT_DEPARTMENT') }}
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY "HUB_HK" ORDER BY "LDTS" DESC, "HASHDIFF" DESC
        ) = 1
    )
    SELECT
        base_src."HUB_HK" AS "DEPARTMENT_HK",
        TRY_CAST(base_src."DEPARTMENT_ID" AS NUMBER(38,0)) AS "DEPARTMENT_ID",
        src_1."DEPARTMENT_NAME" AS "DEPARTMENT_NAME",
        src_1."LOCATION" AS "LOCATION"
    FROM base_src
    LEFT JOIN src_1 ON base_src."HUB_HK" = src_1."HUB_HK"
), source_hashed AS (
    SELECT
        "DEPARTMENT_HK",
        "DEPARTMENT_ID",
        "DEPARTMENT_NAME",
        "LOCATION",
        CAST(SHA2(
        CONCAT_WS(
            '||',
            COALESCE(NULLIF(UPPER(TRIM(CAST(source_row."DEPARTMENT_HK" AS VARCHAR))), ''), '^^'),
            COALESCE(NULLIF(UPPER(TRIM(CAST(source_row."DEPARTMENT_ID" AS VARCHAR))), ''), '^^'),
            COALESCE(NULLIF(UPPER(TRIM(CAST(source_row."DEPARTMENT_NAME" AS VARCHAR))), ''), '^^'),
            COALESCE(NULLIF(UPPER(TRIM(CAST(source_row."LOCATION" AS VARCHAR))), ''), '^^')
        ),
        256
    ) AS VARCHAR(128)) AS "astra_record_hash"
    FROM source_snapshot AS source_row
    WHERE "DEPARTMENT_ID" IS NOT NULL
      AND {{ astra_incremental_impact_predicate("DIM_DEPARTMENT", ["DEPARTMENT_ID"], 'source_row') }}
), source_deduplicated AS (
    SELECT
        "DEPARTMENT_HK",
        "DEPARTMENT_ID",
        "DEPARTMENT_NAME",
        "LOCATION",
        "astra_record_hash"
    FROM source_hashed
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY "DEPARTMENT_ID"
        ORDER BY "astra_record_hash" DESC
    ) = 1
), source_versions AS (
    SELECT
        source_row."DEPARTMENT_HK",
        source_row."DEPARTMENT_ID",
        source_row."DEPARTMENT_NAME",
        source_row."LOCATION",
        CAST(SHA2(
        CONCAT_WS(
            '||',
            COALESCE(NULLIF(UPPER(TRIM(CAST(source_row."DEPARTMENT_ID" AS VARCHAR))), ''), '^^'),
            COALESCE(NULLIF(UPPER(TRIM(CAST(source_row."astra_record_hash" AS VARCHAR))), ''), '^^'),
            COALESCE(NULLIF(UPPER(TRIM(CAST(CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS VARCHAR))), ''), '^^')
        ),
        256
    ) AS VARCHAR(128)) AS "astra_scd2_key",
        source_row."astra_record_hash",
        CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "astra_valid_from",
        CAST(NULL AS TIMESTAMP_NTZ) AS "astra_valid_to",
        TRUE AS "astra_is_current",
        {{ astra_source_sync_watermark() }} AS "astra_source_sync_watermark",
        CAST('ASTRA_DATA' AS VARCHAR) AS "created_by",
        CAST('ASTRA_DATA' AS VARCHAR) AS "modified_by",
        CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "created_date",
        CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "modified_date"
    FROM source_deduplicated AS source_row
)
{% if astra_is_incremental() %}, current_target AS (
    SELECT *
    FROM {{ this }}
    WHERE "astra_is_current" = TRUE
), expired_versions AS (
    SELECT
        target_row."DEPARTMENT_HK",
        target_row."DEPARTMENT_ID",
        target_row."DEPARTMENT_NAME",
        target_row."LOCATION",
        target_row."astra_scd2_key",
        target_row."astra_record_hash",
        target_row."astra_valid_from",
        CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "astra_valid_to",
        FALSE AS "astra_is_current",
        target_row."astra_source_sync_watermark",
        target_row."created_by",
        CAST('ASTRA_DATA' AS VARCHAR) AS "modified_by",
        target_row."created_date",
        CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "modified_date"
    FROM current_target AS target_row
    INNER JOIN source_deduplicated AS source_row
        ON target_row."DEPARTMENT_ID" = source_row."DEPARTMENT_ID"
    WHERE target_row."astra_record_hash" <> source_row."astra_record_hash"
), new_versions AS (
    SELECT source_version.*
    FROM source_versions AS source_version
    LEFT JOIN current_target AS target_row
        ON target_row."DEPARTMENT_ID" = source_version."DEPARTMENT_ID"
    WHERE target_row."astra_scd2_key" IS NULL
       OR target_row."astra_record_hash" <> source_version."astra_record_hash"
)
SELECT
    "DEPARTMENT_HK",
    "DEPARTMENT_ID",
    "DEPARTMENT_NAME",
    "LOCATION",
    "astra_scd2_key",
    "astra_record_hash",
    "astra_valid_from",
    "astra_valid_to",
    "astra_is_current",
    "astra_source_sync_watermark",
    "created_by",
    "modified_by",
    "created_date",
    "modified_date"
FROM expired_versions
UNION ALL
SELECT
    "DEPARTMENT_HK",
    "DEPARTMENT_ID",
    "DEPARTMENT_NAME",
    "LOCATION",
    "astra_scd2_key",
    "astra_record_hash",
    "astra_valid_from",
    "astra_valid_to",
    "astra_is_current",
    "astra_source_sync_watermark",
    "created_by",
    "modified_by",
    "created_date",
    "modified_date"
FROM new_versions
{% else %}
SELECT
    "DEPARTMENT_HK",
    "DEPARTMENT_ID",
    "DEPARTMENT_NAME",
    "LOCATION",
    "astra_scd2_key",
    "astra_record_hash",
    "astra_valid_from",
    "astra_valid_to",
    "astra_is_current",
    "astra_source_sync_watermark",
    "created_by",
    "modified_by",
    "created_date",
    "modified_date"
FROM source_versions
{% endif %}
